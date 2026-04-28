# Migration: Spark Thrift Server → Apache Kyuubi

Tài liệu hướng dẫn đổi connection từ STS sang Kyuubi cho 3 nhóm client. Trong giai đoạn cutover, **chạy song song** STS (port 10000) và Kyuubi (port 10009) — sau khi verify ổn định 1–2 tuần thì tắt STS.

## 1. Beeline / DBeaver / IntelliJ

### Trước (STS)
```
jdbc:hive2://sts-host.data.example.com:10000/default;user=alice;password=...
```

### Sau (Kyuubi)
```
jdbc:hive2://kyuubi.data.example.com:10009/default;user=alice;password=...
```

**Lưu ý**: protocol HiveServer2 giữ nguyên — JDBC driver `org.apache.hive.jdbc.HiveDriver` không đổi. Username **phải là LDAP uid** thật của user; password là LDAP password.

Sau khi cluster Kerberized, có thể dùng:
```
jdbc:hive2://kyuubi.data.example.com:10009/default;principal=kyuubi/_HOST@DATA.EXAMPLE.COM;auth=kerberos
```

## 2. ETL pipeline (Airflow / NiFi / shell)

### Yêu cầu
- Mỗi pipeline phải dùng **service account riêng** đăng ký trong LDAP, không share account giữa các domain.
- Service account phải xuất hiện trong Ranger (sync xong) và được grant policy phù hợp.

### Airflow (HiveOperator → KyuubiOperator hoặc giữ HiveOperator)

```python
# trước: HiveServer2/STS
HiveOperator(
    task_id="load_finance",
    hql="INSERT OVERWRITE TABLE db_finance.fact_tx ...",
    hive_cli_conn_id="sts_default",
)

# sau: trỏ về Kyuubi (vẫn dùng HiveOperator được vì cùng protocol)
HiveOperator(
    task_id="load_finance",
    hql="INSERT OVERWRITE TABLE db_finance.fact_tx ...",
    hive_cli_conn_id="kyuubi_default",  # connection mới
)
```

`kyuubi_default` connection (Airflow UI):
- Host: `kyuubi.data.example.com`
- Port: `10009`
- Login: `etl-finance` (service account đã được grant trong Ranger)
- Schema: `default`
- Extra: `{"auth_mechanism":"PLAIN","use_ssl":true}`

## 3. BI tools (Superset / Tableau / Metabase)

### Khuyến nghị quan trọng
**KHÔNG** dùng "shared service account" cho cả BI deployment — sẽ mất user-level audit trong Ranger. Có 2 mô hình:

- **Per-user JDBC** (recommended): mỗi user login BI tool bằng tài khoản riêng, BI tool dùng credential đó để mở JDBC connection. Superset hỗ trợ qua "Allow user impersonation" nếu kết hợp với OAuth/LDAP login. Tableau hỗ trợ qua "Use credentials from logged-in viewer".
- **Service account + per-user impersonation header**: BI tool kết nối Kyuubi bằng `bi_service` account, kèm `hive.server2.proxy.user=<end_user>` trong JDBC URL. Cần thêm `bi_service` vào `hadoop.proxyuser.bi_service.*` của core-site.xml. Mỗi query Ranger sẽ thấy đúng `<end_user>`.

### Superset connection string (option B)
```
hive+https://bi_service:<password>@kyuubi.data.example.com:10009/default?auth=PLAIN&hive.server2.proxy.user={{ user.username }}
```

### Tableau
Database: Apache Hive · Server: `kyuubi.data.example.com` · Port: `10009` · Authentication: Username & Password.

## 4. Verification checklist sau migrate

- [ ] `SELECT current_user()` từ JDBC trả về chính xác LDAP uid của user.
- [ ] Trong YARN ResourceManager UI, app `kyuubi_<user>_<ts>` có user owner = LDAP uid (không phải `kyuubi`/`spark`).
- [ ] Ranger Audit (Solr) có entry cho mỗi query với đúng username + table.
- [ ] User không có policy → câu SELECT trả về error có chuỗi "Permission denied: user=... cannot access...".
- [ ] BI dashboard render đúng data theo policy (test bằng 2 account khác nhau).

## 5. Rollback

Trong giai đoạn song song:
- Đổi connection string ngược về `:10000` cho client gặp issue.
- Disable Ranger policy block legitimate workflow trong Ranger Admin (KHÔNG xoá — disable để giữ history).

Sau khi tắt STS:
- Khởi động lại STS từ config snapshot (`docs/runbook.md` mục "Pre-cutover snapshot").
