# single
HOST = "192.168.0.54"
PORT = 8848
USER = "admin"
PASSWD = "123456"
# cluster
HOST_CLUSTER = "192.168.0.54"
PORT_CONTROLLER = 9900
PORT_AGENT = 9901
PORT_DNODE1 = 9902
PORT_DNODE2 = 9903
PORT_DNODE3 = 9904
PORT_CNODE1 = 9905
USER_CLUSTER = "admin"
PASSWD_CLUSTER = "123456"
# work_dir
WORK_DIR = "/opt/downloads/test/"
REMOTE_WORK_DIR = "/opt/downloads/test/"
# data_dir
DATA_DIR = '/opt/downloads/data/'
LOCAL_DATA_DIR = "/opt/downloads/data/"
# report
REPORT = False
HOST_REPORT = "192.168.100.26"
PORT_REPORT = 35999
USER_REPORT = "admin"
PASSWD_REPORT = "123456"
HA_STREAM_GROUP_ID = 2
HA_MVCC_GROUP_ID = 3
# oauth (SSO 使用，连接地址复用上面的 HOST / PORT)
OAUTH_USER = "testuser"  # OAuth 登录后 DolphinDB 侧映射出的用户名，用例断言用
KEYCLOAK_TOKEN_URL = "http://192.168.0.114/realms/myapp-realm/protocol/openid-connect/token"
CLIENT_ID = "ddb-refresh-test"
CLIENT_SECRET = "Ox5CuycXafUfiG41dLl6QNeI0HRqJtgm"
USERNAME = "testuser"  # Keycloak 账号，换 token 用
PASSWORD = "test123"