# Runbook: Triển khai & Vận hành Authorization Layer

## Thứ tự triển khai

| # | Việc | Owner | Pre-requisite |
|---|---|---|---|
| 1 | Kerberize cluster (KDC, principals, keytabs) | Platform/Security | KDC hạ tầng |
| 2 | Render `hadoop/core-site.xml` + `hadoop/hdfs-site.xml`, restart HDFS | Platform | (1) |
| 3 | Render `hive-metastore/hive-site.xml` + cài Ranger HMS plugin, restart HMS | Platform | (1) |
| 4 | Cài Ranger Admin (nếu chưa có) + UserSync (`ranger/usersync.properties`) | Security | LDAP credentials |
| 5 | Cài Ranger HDFS plugin + import bootstrap policies | Security | (2)(4) |
| 6 | Cài Kyuubi server + drop `kyuubi-spark-authz` jar | Platform | (1)(3) |
| 7 | Render `kyuubi/*.conf` + `kyuubi/ranger-spark-security.xml`, start Kyuubi | Platform | (4)(6) |
| 8 | Verify (xem mục Verification dưới) | Platform + QA | (7) |
| 9 | Migrate clients (xem `migration-from-sts.md`) | App teams | (8) |
| 10 | Tắt STS sau 1–2 tuần chạy song song | Platform | (9) |

## Interim mitigations (nếu chưa Kerberize)

Nếu phải go-live trước khi có Kerberos, áp dụng mọi biện pháp sau:

1. **Network isolation**: dùng iptables / security group chặn HDFS NN/DN port (8020, 9000, 50010, 1019) từ mọi nguồn ngoại trừ:
   - Hadoop daemons trong cluster
   - Hive Metastore host(s)
   - Kyuubi server host(s)
   - Ranger Admin host (cho lookup)
   → User KHÔNG thể bypass Kyuubi để gọi HDFS trực tiếp.
2. **Disable HDFS web UI public access** (chỉ admin VLAN).
3. **Disable webhdfs** trên NameNode (`dfs.webhdfs.enabled=false`) hoặc bind chỉ trên admin interface.
4. **Force user-facing entrypoint = Kyuubi**: gỡ khả năng spark-submit từ edge node của end user; ETL chạy từ host quản lý (Airflow worker).
5. **Disable HiveServer2** nếu có cài (chỉ HMS, Kyuubi).

## Verification

### A. Identity propagation (smoke test)

```bash
beeline -u "jdbc:hive2://kyuubi:10009/default;user=alice" -p "$ALICE_PWD" \
  -e "SELECT current_user(), current_database();"
# Expect: alice, default
```

```bash
yarn application -list -appStates RUNNING | grep alice
# Expect: thấy app SparkSession owned by 'alice'
```

### B. Authorization enforcement

Setup:
- Tạo policy: `finance-analysts` được SELECT trên `db_finance.*`.
- User `alice` ∈ `finance-analysts`, user `bob` không thuộc group này.

```sql
-- alice
SELECT count(*) FROM db_finance.transactions;   -- OK

-- bob
SELECT count(*) FROM db_finance.transactions;
-- Expect error chứa: "Permission denied: user [bob] does not have [SELECT] privilege on [db_finance/transactions]"
```

Kiểm tra Ranger Admin → Audit → Access:
- 2 dòng audit, đúng username, đúng resource, 1 ALLOWED + 1 DENIED.

### C. HDFS defense-in-depth

Sau khi Kerberize, từ edge node:
```bash
kinit bob@DATA.EXAMPLE.COM
hdfs dfs -ls /warehouse/db_finance/transactions
# Expect: Permission denied bởi Ranger HDFS plugin (không phải POSIX).
```

### D. Hive Metastore enforcement

```sql
-- bob từ Kyuubi:
SHOW TABLES IN db_finance;
-- Expect: empty list (Ranger filter), KHÔNG phải full list.
```

### E. Ranger Admin downtime resilience

1. Stop Ranger Admin.
2. Chạy query đã có policy cache → vẫn enforce đúng (đọc từ `policy.cache.dir`).
3. Start lại Ranger Admin, verify plugin re-sync.

## Pre-cutover snapshot

Trước khi tắt STS, snapshot config để rollback nhanh:

```bash
tar czf /backup/sts-config-$(date +%F).tgz \
  /etc/spark/conf/ \
  /etc/hive/conf/ \
  /var/log/spark2/sts/
```

Lưu vào HDFS `/backup/sts-config/` + offsite.

## Common issues

| Symptom | Likely cause | Fix |
|---|---|---|
| `User: kyuubi is not allowed to impersonate alice` | Thiếu `hadoop.proxyuser.kyuubi.*` trong core-site, hoặc chưa restart HDFS sau update | Update + restart NN |
| Ranger Audit thấy user = `kyuubi` thay vì end-user | Spark engine đang share level SERVER, hoặc chưa load `RangerSparkExtension` | Set `kyuubi.engine.share.level=USER` + check `spark.sql.extensions` |
| Query bị deny dù policy có grant | Group chưa sync về Ranger | Run UserSync ngay (`./ranger-usersync-services.sh start`), check Ranger UI → Settings → Users/Groups |
| Plugin không kết nối Ranger Admin | TLS / firewall | Check `ranger-policymgr-ssl.xml` truststore, telnet port 6182 |
| `SHOW TABLES` trả full list dù không có policy | HMS plugin chưa load | Verify `hive.security.metastore.authorization.manager` trong hive-site.xml HMS |

## Operational SLOs (đề xuất)

- Ranger UserSync interval: **6 phút** (đã cấu hình `SYNC_INTERVAL=360`).
- Plugin policy refresh: **30s** (`pollIntervalMs=30000`).
- Audit retention (Solr): **90 ngày** hot, archive về HDFS `audit-archive/`.
- Kyuubi engine idle timeout: **30 phút**, để engine tự release resource khi user không query.
