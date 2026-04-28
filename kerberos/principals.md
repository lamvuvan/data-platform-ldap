# Kerberos Principals & Keytabs

Danh sách principal cần tạo trên KDC. Realm placeholder: `DATA.EXAMPLE.COM`.

## Service principals

| Principal | Host | Keytab path | Component dùng |
|---|---|---|---|
| `hdfs/_HOST@DATA.EXAMPLE.COM` | mỗi NameNode/DataNode | `/etc/security/keytabs/hdfs.service.keytab` | HDFS daemons |
| `HTTP/_HOST@DATA.EXAMPLE.COM` | mỗi Hadoop node có web UI | `/etc/security/keytabs/spnego.service.keytab` | SPNEGO web UI |
| `hive/_HOST@DATA.EXAMPLE.COM` | Hive Metastore host(s) | `/etc/security/keytabs/hive.service.keytab` | HMS |
| `kyuubi/_HOST@DATA.EXAMPLE.COM` | mỗi Kyuubi server host | `/etc/security/keytabs/kyuubi.service.keytab` | Kyuubi server |
| `spark/_HOST@DATA.EXAMPLE.COM` | mỗi Kyuubi/Spark gateway host | `/etc/security/keytabs/spark.service.keytab` | Spark engines (driver) |
| `rangeradmin/_HOST@DATA.EXAMPLE.COM` | Ranger Admin host | `/etc/security/keytabs/rangeradmin.keytab` | Ranger Admin |
| `rangerusersync/_HOST@DATA.EXAMPLE.COM` | Ranger UserSync host | `/etc/security/keytabs/rangerusersync.keytab` | Ranger UserSync |
| `rangerlookup/_HOST@DATA.EXAMPLE.COM` | Ranger Admin host | `/etc/security/keytabs/rangerlookup.keytab` | Resource lookup từ plugin |

> `_HOST` được Hadoop tự thay bằng FQDN tại runtime; phải tạo principal cho **từng host cụ thể** trên KDC.

## Tạo principal (kadmin)

```bash
kadmin.local <<EOF
addprinc -randkey hdfs/nn1.data.example.com@DATA.EXAMPLE.COM
addprinc -randkey hdfs/dn1.data.example.com@DATA.EXAMPLE.COM
addprinc -randkey HTTP/nn1.data.example.com@DATA.EXAMPLE.COM
addprinc -randkey hive/hms1.data.example.com@DATA.EXAMPLE.COM
addprinc -randkey kyuubi/kyuubi1.data.example.com@DATA.EXAMPLE.COM
addprinc -randkey spark/kyuubi1.data.example.com@DATA.EXAMPLE.COM
# ... lặp lại cho từng host
EOF
```

## Export keytab

```bash
kadmin.local -q "xst -k /etc/security/keytabs/kyuubi.service.keytab kyuubi/kyuubi1.data.example.com@DATA.EXAMPLE.COM"
chown kyuubi:hadoop /etc/security/keytabs/kyuubi.service.keytab
chmod 400 /etc/security/keytabs/kyuubi.service.keytab
```

## End-user principals

End user **không cần** principal Kerberos riêng nếu Kyuubi auth = LDAP — Kyuubi sẽ proxy-impersonate user xuống Hadoop bằng service ticket của `kyuubi/_HOST`. Hadoop trust impersonation thông qua `hadoop.proxyuser.kyuubi.*` (xem `hadoop/core-site.xml`).
