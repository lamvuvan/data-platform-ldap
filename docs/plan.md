# Plan: Bổ sung Authorization (Ranger) cho Data Platform — fix vấn đề "nhảy user" trên Spark Thrift Server

## Context

**Hiện trạng**
- Storage: HDFS
- Catalog: Hive Metastore
- Compute: Apache Spark + **Spark Thrift Server (STS)**
- AuthN: LDAP (simple auth, **chưa có Kerberos**)
- AuthZ: Apache Ranger (đã triển khai)
- STS phục vụ đồng thời: ad-hoc query (beeline/DBeaver), ETL pipeline, BI tool (Superset/Tableau/Metabase)
- Yêu cầu phân quyền: **table/database-level** (không cần column masking / row filter)

**Vấn đề cốt lõi**
1. STS chạy như một JVM duy nhất với service user (vd `spark`). Khi client connect qua JDBC với LDAP user, STS tạo HiveSession nhưng SparkSession & truy cập HDFS/Metastore vẫn dùng JVM owner → **Ranger nhận sai subject** ("nhảy user").
2. STS có `spark.sql.hive.thriftServer.singleSession` = true mặc định → user context dễ leak giữa các session.
3. Không có Kerberos → ngay cả khi cấu hình `doAs`, HDFS tin client-supplied username, dễ giả mạo bằng `HADOOP_USER_NAME`.
4. Ranger Hive plugin gốc cài trên HiveServer2, không intercept được Spark Catalyst của STS.

**Outcome mong muốn**
- Mỗi câu lệnh SQL từ user A được Ranger evaluate đúng identity của user A.
- Ranger policy table/database-level enforce nhất quán cho cả 3 use case (ad-hoc, ETL, BI).
- Có path nâng cấp lên column-level/masking trong tương lai mà không phải đập đi làm lại.

---

## Recommended Approach

**Migrate STS → Apache Kyuubi + Ranger HDFS plugin + Ranger Hive Metastore plugin + Kyuubi Authz (Spark plugin).**

Lý do chọn Kyuubi thay vì giữ STS:
- Kyuubi được thiết kế multi-tenant: mỗi user (hoặc group) có **Spark engine riêng**, doAs/proxyUser là native thay vì workaround.
- Kyuubi tương thích HiveServer2 protocol → beeline/DBeaver/Superset/Tableau JDBC giữ nguyên connection string (chỉ đổi host:port).
- Kyuubi Authz extension (kyuubi-spark-authz) gắn thẳng vào Spark Catalyst → Ranger thấy đúng end-user, không phụ thuộc vào hành vi `singleSession` của STS.
- Vẫn dùng được Ranger admin & policy hiện có (chỉ thêm service definition cho Spark/Kyuubi).

Sau khi migrate, Ranger sẽ enforce ở **3 lớp** (defense-in-depth):
1. **Kyuubi Authz** → table/database-level tại Spark engine (lớp chính, fine-grained tương lai).
2. **Hive Metastore Ranger plugin** → bảo vệ DDL & metadata access.
3. **Ranger HDFS plugin** → bảo vệ raw path (ngăn truy cập trực tiếp bypass engine).

---

## Architecture Flow

```
LDAP (AuthN)
   │
   ├─► Ranger UserSync (LDAP → Ranger users/groups)
   │
   └─► Kyuubi Server (PLAIN/LDAP auth, HiveServer2 protocol)
           │  authenticated end-user U
           ▼
       Spark Engine (USER share level, run as U via proxyUser)
           │
           ├─► Kyuubi Authz extension ──► Ranger Admin (policy decision tại Spark Catalyst)
           │
           ├─► Hive Metastore (Ranger HMS plugin enforce metadata)
           │
           └─► HDFS (Ranger HDFS plugin enforce path-level)
```

---

## Critical Prerequisite: Kerberos

**Không có Kerberos, impersonation chỉ là "trust client".** Bất kỳ ai set `HADOOP_USER_NAME=admin` rồi gọi HDFS trực tiếp cũng bypass được Ranger.

Plan có 2 nhánh:
- **Nhánh A (khuyến nghị)**: Triển khai Kerberos trước, rồi mới làm các bước dưới. Đây là bắt buộc nếu muốn end-to-end secure.
- **Nhánh B (tạm thời)**: Nếu chưa kịp Kerberos, **chặn mọi đường truy cập HDFS trực tiếp** (firewall NameNode/DataNode chỉ cho phép Kyuubi/HMS service host), chỉ cho phép user kết nối qua Kyuubi JDBC. Ranger HDFS plugin vẫn cài để defense-in-depth nhưng identity không trust được nếu user lách.

Plan dưới đây giả định **Nhánh A** là target cuối; bước Kerberize có thể tách thành work item riêng.

---

## Implementation Steps & Repo Layout

Repo `data-platform-ldap` hiện trống — sẽ tạo cấu trúc sau:

```
data-platform-ldap/
├── README.md
├── kerberos/
│   ├── krb5.conf.j2
│   └── principals.md                  # danh sách principal cần tạo
├── hadoop/
│   ├── core-site.xml                  # hadoop.proxyuser.kyuubi.{hosts,groups,users}
│   └── hdfs-site.xml                  # dfs.permissions.enabled, ranger plugin
├── hive-metastore/
│   ├── hive-site.xml                  # metastore-only config
│   └── ranger-hive-security.xml       # Ranger HMS plugin
├── kyuubi/
│   ├── kyuubi-defaults.conf           # auth=LDAP, engine.share.level=USER, doAs
│   ├── kyuubi-env.sh
│   ├── spark-defaults.conf            # spark.sql.extensions=...RangerSparkExtension
│   └── ranger-spark-security.xml      # Kyuubi Authz / Ranger Spark plugin config
├── ranger/
│   ├── usersync.properties            # LDAP → Ranger sync
│   ├── service-defs/
│   │   └── spark-kyuubi-service.json  # service definition cho Kyuubi (nếu cần)
│   └── policies/
│       └── bootstrap-policies.json    # default deny + admin grant
└── docs/
    ├── migration-from-sts.md          # hướng dẫn đổi JDBC URL cho ETL/BI
    └── runbook.md
```

### Step-by-step

1. **Ranger UserSync với LDAP**
   - Cấu hình `ranger/usersync.properties` để pull users/groups từ LDAP server hiện có.
   - Verify: user/group xuất hiện trong Ranger Admin UI.

2. **Cài Kyuubi server** (1.8+ cho Spark 3.x)
   - `kyuubi/kyuubi-defaults.conf`:
     - `kyuubi.authentication=LDAP` (cùng LDAP với STS hiện tại)
     - `kyuubi.engine.share.level=USER` (mỗi user 1 engine; có thể đổi `GROUP` để tiết kiệm resource)
     - `kyuubi.engine.user.isolated.spark.session=true`
     - `kyuubi.session.engine.initialize.timeout=PT3M`
   - Configure proxy user: `core-site.xml` thêm `hadoop.proxyuser.kyuubi.hosts/groups/users=*`.

3. **Cài Kyuubi Authz extension (Ranger Spark plugin)**
   - Drop jar `kyuubi-spark-authz_2.12-<ver>.jar` vào `$SPARK_HOME/jars`.
   - `kyuubi/spark-defaults.conf` set `spark.sql.extensions=org.apache.kyuubi.plugin.spark.authz.ranger.RangerSparkExtension`.
   - `kyuubi/ranger-spark-security.xml`: trỏ về Ranger Admin URL, service name (vd `spark_kyuubi_prod`).
   - Tạo service tương ứng trong Ranger Admin (dùng service-def `hive` hoặc service-def Spark riêng).

4. **Ranger Hive Metastore plugin**
   - Cài plugin trên HMS host, `hive-metastore/ranger-hive-security.xml` trỏ Ranger Admin.
   - Service name khớp với service đã tạo.

5. **Ranger HDFS plugin**
   - Cài trên NameNode, đảm bảo `dfs.namenode.inode.attributes.provider.class` = RangerHdfsAuthorizer.
   - Tạo policy default-deny + grant `kyuubi`, `hive`, `hdfs`, `ranger` được full access path warehouse.

6. **Bootstrap Ranger policies**
   - Default deny ở cả 3 service.
   - Allow group `data-admins` full access.
   - Mẫu policy cho từng database/table theo data domain (ví dụ).

7. **Migrate clients**
   - **ETL**: đổi JDBC URL từ `jdbc:hive2://sts-host:10000/...` sang `jdbc:hive2://kyuubi-host:10009/...`. ETL service account phải có entry trong LDAP + Ranger policy.
   - **BI**: tương tự, đổi connection trong Superset/Tableau/Metabase. Lưu ý: nếu BI dùng "shared service user" thì sẽ mất user-level audit → khuyến nghị BI tool dùng pass-through auth (per-user JDBC) hoặc impersonation header.
   - **Beeline/DBeaver**: cập nhật doc nội bộ.

8. **Tắt Spark Thrift Server** (sau khi verify Kyuubi ổn định 1–2 tuần — chạy song song)
   - Stop service, gỡ port 10000 cũ (hoặc map sang Kyuubi để giảm impact client).

---

## Verification

End-to-end test sau khi triển khai:

1. **Identity propagation**
   - User `alice` (LDAP) connect Kyuubi → chạy `SELECT current_user()` → kết quả phải là `alice`, không phải `kyuubi`/`spark`.
   - User `bob` connect cùng lúc → `SELECT current_user()` ra `bob`, hai session chạy trên 2 Spark engine riêng (`yarn application -list` thấy 2 app khác nhau, queue/owner đúng).

2. **Ranger enforcement (table-level)**
   - Tạo policy chỉ cho `alice` đọc `db_finance.transactions`.
   - `alice` SELECT → OK; `bob` SELECT → bị deny với message từ Ranger.
   - Kiểm tra Ranger Admin → Audit: 2 dòng audit với đúng username.

3. **Metadata enforcement**
   - `bob` chạy `SHOW TABLES IN db_finance` → chỉ thấy bảng được phép, hoặc bị block tùy policy.

4. **HDFS enforcement (defense-in-depth)**
   - Sau khi Kerberize: `bob` chạy `hdfs dfs -ls /warehouse/db_finance/transactions` từ edge node → bị Ranger HDFS plugin deny.
   - Trước khi Kerberize: verify firewall block traffic HDFS từ ngoài Kyuubi/HMS subnet.

5. **ETL & BI smoke test**
   - Chạy 1 ETL pipeline qua endpoint mới, đảm bảo throughput không regression đáng kể.
   - Login Superset bằng 2 user khác nhau, verify dashboard data tuân theo policy.

6. **Ranger audit completeness**
   - Mọi access event xuất hiện trong Ranger Audit (Solr/ES backend), grep được theo username + table.

---

## Rollback Strategy

- Chạy Kyuubi **song song** với STS trong giai đoạn migrate (port khác nhau, vd 10000 cho STS, 10009 cho Kyuubi).
- Ranger policies có thể disable nhanh trong UI nếu policy block legitimate workload.
- Giữ snapshot config STS hiện tại để revert nếu cần.

---

## Open items cần user xác nhận trước khi execute

1. Quyết định cuối cùng STS vs Kyuubi (plan đang giả định Kyuubi).
2. Timeline Kerberos: làm trước, song song, hay sau?
3. Engine share level Kyuubi: `USER` (an toàn nhất, tốn RAM) hay `GROUP` (tiết kiệm)?
4. ETL pipeline có chạy bằng service account riêng cho từng domain hay 1 account chung?
