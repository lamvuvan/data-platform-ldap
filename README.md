# data-platform-ldap

Configuration scaffolding để bổ sung **authorization** (Apache Ranger) cho data platform hiện tại, đồng thời fix vấn đề **"nhảy user"** trên Spark Thrift Server (STS) khi tích hợp với Ranger.

## Stack hiện tại

| Layer | Component |
|---|---|
| Storage | HDFS |
| Catalog | Hive Metastore |
| Compute (cũ) | Apache Spark + Spark Thrift Server |
| Compute (mới — đề xuất) | Apache Spark + **Apache Kyuubi** |
| AuthN | LDAP (PLAIN bind) |
| AuthZ | Apache Ranger |

## Vấn đề muốn giải quyết

Spark Thrift Server (STS) chia sẻ một `SparkSession` cấp JVM, dù client connect bằng LDAP user nào thì truy cập HDFS / Hive Metastore vẫn dùng JVM owner (vd `spark`). Hệ quả: Ranger nhận sai subject → policy enforce sai. Không có Kerberos thì impersonation chỉ là "trust client", càng không an toàn.

## Giải pháp

Migrate STS → **Apache Kyuubi** (multi-tenant, HiveServer2 protocol-compatible) + **Kyuubi Authz** (Ranger Spark plugin) + **Ranger HMS plugin** + **Ranger HDFS plugin**.

```
LDAP ──► Ranger UserSync
LDAP ──► Kyuubi (PLAIN/LDAP) ──► Spark engine per-user (proxyUser)
                                        │
                                        ├─► Kyuubi Authz ─► Ranger Admin
                                        ├─► Hive Metastore (Ranger HMS plugin)
                                        └─► HDFS (Ranger HDFS plugin)
```

## Repo layout

```
.
├── kerberos/          # krb5.conf template, principal list (foundation)
├── hadoop/            # core-site / hdfs-site fragments (proxyuser, ranger plugin)
├── hive-metastore/    # hive-site, ranger-hive-security.xml
├── kyuubi/            # kyuubi-defaults, spark-defaults, ranger-spark-security
├── ranger/            # usersync, service-defs, bootstrap policies
└── docs/              # migration-from-sts.md, runbook.md
```

## Rollout overview

1. (Foundation) Triển khai Kerberos. Nếu chưa làm ngay, xem `docs/runbook.md` mục "interim mitigations".
2. Cấu hình Ranger UserSync với LDAP server hiện có.
3. Cài Kyuubi server + Kyuubi Authz extension.
4. Cài Ranger plugin cho HMS + HDFS.
5. Bootstrap policy default-deny + admin grant.
6. Migrate ETL & BI từ STS endpoint (`:10000`) sang Kyuubi (`:10009`).
7. Verify (xem `docs/runbook.md`), chạy song song 1–2 tuần, sau đó tắt STS.

## Lưu ý

- File trong repo này là **template / fragment**, không phải config production hoàn chỉnh. Các giá trị placeholder (`<...>`) phải thay bằng giá trị môi trường thực tế trước khi deploy.
- Quyết định cuối cùng STS-vs-Kyuubi, timeline Kerberos, engine share level... còn open — xem cuối plan và `docs/runbook.md`.
