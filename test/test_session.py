import inspect
import re
import subprocess
import sys
import threading
import time
import warnings
import os

import dolphindb as ddb
import dolphindb.settings as keys
import numpy as np
import pandas as pd
import pytest
from dolphindb.logger import Sink
from numpy.testing import assert_array_equal
from pandas._testing import assert_frame_equal
from pydantic import ValidationError
from basic_testing.utils import equalPlus
from datetime import timedelta

from basic_testing.prepare import random_string
from basic_testing.utils import operateNodes
from setup.settings import HOST, PORT, USER, PASSWD, HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER, \
    PORT_DNODE1, PORT_DNODE2, PORT_DNODE3, HA_MVCC_GROUP_ID

from setup.proxy import measure_down_bytes

BIG_COMPRESSIBLE_SCRIPT = 'table(take(1, 200000) as a, take("abcdefgh", 200000) as b)'
class TestSession:
    conn = ddb.session(HOST, PORT, USER, PASSWD)

    def test_session_protocol_error(self):
        with pytest.raises(Exception, match="Protocol 4 is not supported. "):
            ddb.Session(HOST, PORT, USER, PASSWD, protocol=4)
        with pytest.raises(Exception, match="The Arrow protocol does not support compression."):
            ddb.Session(HOST, PORT, USER, PASSWD, protocol=keys.PROTOCOL_ARROW, compress=True)

    @pytest.mark.parametrize('_pickle', [True, False], ids=["PICKLE_OPEN", "PICKLE_CLOSE"])
    @pytest.mark.parametrize('_protocol', [keys.PROTOCOL_ARROW, keys.PROTOCOL_DEFAULT,
                                           keys.PROTOCOL_DDB, keys.PROTOCOL_PICKLE, None],
                             ids=["ARROW", "DEFAULT", "DDB", "PICKLE", "UNSOUPPORTED"])
    def test_session_parameter_enablePickle_protocol(self, _pickle, _protocol):
        if _pickle and _protocol != keys.PROTOCOL_DEFAULT:
            with pytest.raises(RuntimeError,
                               match='When enablePickle=true, the parameter protocol must not be specified. '):
                ddb.session(HOST, PORT, USER, PASSWD,
                            enablePickle=_pickle, protocol=_protocol)
        elif _protocol is None:
            with pytest.raises(ValidationError):
                ddb.session(HOST, PORT, USER, PASSWD,
                            enablePickle=_pickle, protocol=_protocol)
        else:
            conn1 = ddb.session(HOST, PORT, USER, PASSWD,
                                enablePickle=_pickle, protocol=_protocol)
            assert conn1.run("1+1") == 2

    @pytest.mark.parametrize('user', [USER, "adminxxxx", ""], ids=["T_USER", "F_USER", "N_USER"])
    @pytest.mark.parametrize('passwd', [PASSWD, "123456777888", ""], ids=["T_PASSWD", "F_PASSWD", "N_PASSWD"])
    def test_session_init_user_passwd(self, user, passwd):
        if user == USER and passwd == PASSWD:
            conn1 = ddb.session(HOST, PORT, user, passwd)
            res = conn1.run("1+1")
            assert res == 2
        elif user == "":
            conn1 = ddb.session(HOST, PORT, user, passwd)
            try:
                conn1.run("1+1")
            except RuntimeError:
                assert True
        else:
            result = subprocess.run([sys.executable, '-c',
                                     "import dolphindb as ddb;"
                                     f"conn=ddb.Session('{HOST}', {PORT}, '{user}', '{passwd}');"
                                     ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
            assert "The user name or password is incorrect" in result.stdout

    def test_session_init_enableASYNC(self):
        func_name = inspect.currentframe().f_code.co_name
        self.conn.run(f"""
            t=table(`1`2`3 as col1, 1 2 3 as col2);
            share t as `{func_name};
        """)
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, enableASYNC=True)
        conn1.run(f"for(i in 1..5){{tableInsert({func_name}, string(i), i);sleep(1000)}}")

    @pytest.mark.parametrize('_compress', [True, False], ids=["COMPRESS_OPEN", "COMPRESS_CLOSE"])
    @pytest.mark.parametrize('_pickle', [True, False], ids=["PICKLE_OPEN", "PICKLE_CLOSE"])
    def test_session_init_enableChunkGranularityConfig(self, _compress, _pickle):
        num = 10
        dbpath = "dfs://test_" + random_string(5)
        tablename = "dfs_tab"
        if self.conn.run("bool(getConfig()[`enableChunkGranularityConfig])") == "0":
            pytest.skip(reason="skip this case when server's 'enableChunkGranularityConfig' is False")
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, enableChunkGranularityConfig=True, compress=_compress,
                            enablePickle=_pickle)
        dates = np.array(pd.date_range(start='2000-01-01', end='2000-12-30', freq="D"), dtype="datetime64[D]")
        conn1.run(f"if(existsDatabase('{dbpath}')){{dropDatabase('{dbpath}')}}")
        db = conn1.database(dbName="test_dfs", partitionType=keys.VALUE, partitions=dates,
                            dbPath=dbpath, engine="TSDB", atomic="TRANS", chunkGranularity="DATABASE")
        t = conn1.table(data=conn1.run("table(100:0, `col1`col2`col3, [INT,INT,DATE])"))
        db.createPartitionedTable(table=t, tableName=tablename, partitionColumns="col3", sortColumns="col2")
        threads = []

        def insert_job(host: str, port: int, dbpath: str, tableName: str):
            conn = ddb.session()
            conn.connect(host, port, USER, PASSWD)
            try:
                for _ in range(10):
                    conn.run(f"""
                        t=table(100:0, `col1`col2`col3, [INT,INT,DATE]);
                        tableInsert(t,rand(1000,1), rand(1000,1), 2000.01.01);
                        loadTable('{dbpath}',`{tableName}).append!(t);
                    """)
            except RuntimeError:
                pass
            conn.close()

        for _ in range(num):
            threads.append(threading.Thread(target=insert_job, args=(HOST, PORT, dbpath, tablename)))
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        assert (int(self.conn.run(f"exec count(*) from loadTable('{dbpath}',`{tablename})")) > 0)
        assert (int(self.conn.run(f"exec count(*) from loadTable('{dbpath}',`{tablename})")) < num * 10)
        conn1.dropDatabase(dbpath)
        conn1.close()

    def test_session_init_parser_default(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD)
        conn1.run("""
            a=[1,2,3]
            b=(12,3,4)
        """)
        assert conn1.run("type(a)") == 4  # FAST INT VECTOR
        assert conn1.run("type(b)") == 25  # ANY VECTOR

    def test_session_init_parser_dolphindb(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, parser="dolphindb")
        conn1.run("""
            a=[1,2,3]
            b=(12,3,4)
        """)
        assert conn1.run("type(a)") == 4  # FAST INT VECTOR
        assert conn1.run("type(b)") == 25  # ANY VECTOR

    def test_session_init_parser_python(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, parser="python")
        conn1.run("""
            a=[1,2,3]
            b={1,2,3}
            c={1:1,2:2}
            d=(12,3,4)
        """)
        assert conn1.run("type(a)") == "list"
        assert conn1.run("type(b)") == "set"
        assert conn1.run("type(c)") == "dict"
        assert conn1.run("type(d)") == "tuple"

    def test_session_init_parser_kdb(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, parser="kdb")
        conn1.run("""
            t1: 12 2;
            t2: `a`b`c!1 2 3;
            t:([] name:`tom`dick`harry`jack`jill;sex:`m`m`m`m`f;eye:`blue`green`blue`blue`gray);
            select name,eye by sex from t;
        """)
        assert conn1.run("type(t1)") == 7  # kdb整数列表
        assert conn1.run("type(t2)") == 99  # kdb字典

    def test_session_init_python_false_parser_int(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, python=False, parser=1)
        conn1.run("""
                    a=[1,2,3]
                    b=(12,3,4)
                """)
        assert conn1.run("type(a)") == 4  # FAST INT VECTOR
        assert conn1.run("type(b)") == 25  # ANY VECTOR

    def test_session_init_python_true_parser_kdb(self):
        with pytest.raises(RuntimeError, match="The parameter parser must not be specified when python=true"):
            conn1 = ddb.session(HOST, PORT, USER, PASSWD, python=True, parser="kdb")

    def test_session_init_enableASYN_Warning(self):
        warnings.filterwarnings('error')
        with pytest.raises(Warning):
            ddb.session(HOST, PORT, USER, PASSWD, enableASYN=True)

    def test_session_init_enableSSL(self):
        connSSL = ddb.session(HOST, PORT, USER, PASSWD, enableSSL=True)
        assert connSSL.run("getConfig()[`enableHTTPS]")
        a = [1, 2, 3]
        b = ['AAPL', 'AMZN', 'GOOG']
        c = [1.2, 2.3, 3.4]
        d = np.array(['2012-06-13', '2012-06-14', '2012-06-15'], dtype='datetime64[ns]')
        connSSL.upload({'a': a, 'b': b, 'c': c, 'd': d})
        t = connSSL.run("t=table(a as col1, b as col2, c as col3, d as col4);t")
        ex_df = pd.DataFrame({'col1': a, 'col2': b, 'col3': c, 'col4': d})
        assert_frame_equal(t, ex_df)

    @pytest.mark.parametrize('user', [USER, "adminxxxx", ""], ids=["T_USER", "F_USER", "N_USER"])
    @pytest.mark.parametrize('passwd', [PASSWD, "123456777888", ""], ids=["T_PASSWD", "F_PASSWD", "N_PASSWD"])
    def test_session_connect_user_passwd(self, user, passwd):
        conn1 = ddb.session()
        if user == USER and passwd == PASSWD:
            conn1.connect(HOST, PORT, user, passwd)
            res = conn1.run("1+1")
            assert res == 2
        elif user == "":
            conn1.connect(HOST, PORT, user, passwd)
            try:
                conn1.run("1+1")
            except RuntimeError:
                assert True
        else:
            result = subprocess.run([sys.executable, '-c',
                                     "import dolphindb as ddb;"
                                     "conn=ddb.Session();"
                                     f"conn.connect('{HOST}', {PORT}, '{user}', '{passwd}')"
                                     ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
            assert "The user name or password is incorrect" in result.stdout

    def test_session_connect_startup(self):
        conn1 = ddb.session()
        startup_script = "tab=table(`1`2`3 as col1,4 5 6 as col2)"
        conn1.connect(HOST, PORT, USER, PASSWD, startup_script)
        res = all(conn1.run("tab1=table(`1`2`3 as col1,4 5 6 as col2);each(eqObj,tab1.values(),tab.values())"))
        assert res

    def test_session_connect_close(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD)
        ans = conn1.run("1+2")
        assert ans == 3
        c3 = conn1.isClosed()
        assert not c3
        conn1.close()
        with pytest.raises(Exception):
            conn1.run("1+2")
        c4 = conn1.isClosed()
        assert c4

    @pytest.mark.parametrize('user', [USER, "adminxxxx"], ids=["T_USER", "F_USER"])
    @pytest.mark.parametrize('passwd', [PASSWD, "123456777888"], ids=["T_PASSWD", "F_PASSWD"])
    def test_session_login_user_passwd(self, user, passwd):
        conn1 = ddb.session(HOST, PORT)
        if user == USER and passwd == PASSWD:
            conn1.login(user, passwd)
            res = conn1.run("1+1")
            assert res == 2
        elif user == "" and passwd == "":
            conn1.login(user, passwd)
            with pytest.raises(Exception):
                conn1.run("1+1")
        else:
            with pytest.raises(RuntimeError):
                conn1.login(user, passwd)

    def test_session_func_loadTableBySQL_when_define_a_para_called_db(self):
        func_name = inspect.currentframe().f_code.co_name
        db_name = f"dfs://{func_name}"
        tableName = "tmp"
        if self.conn.existsDatabase(db_name):
            self.conn.dropDatabase(db_name)
        db = self.conn.database(dbName='mydb', partitionType=keys.VALUE, partitions=[1, 2, 3], dbPath=db_name)
        df = pd.DataFrame({'c1': np.array([1, 2, 3], dtype='int32'), 'c2': ['a', 'b', 'c']})
        t = self.conn.table(data=df)
        db.createPartitionedTable(t, tableName, partitionColumns='c1').append(t)
        self.conn.run("db = 'str_tmp'")
        res = self.conn.loadTableBySQL(tableName, db_name, sql=f"select * from {tableName} where c1 =3").toDF()
        assert_frame_equal(res, pd.DataFrame({'c1': np.array([3], dtype='int32'), 'c2': ['c']}))
        assert self.conn.run("db") == 'str_tmp'

    def test_session_print_msg_in_console(self):
        script = "\
            a=int(1);\
            b=bool(1);\
            c=char(1);\
            d=NULL;\
            ee=short(1);\
            f=long(1);\
            g=date(1);\
            h=month(1);\
            i=time(1);\
            j=minute(1);\
            k=second(1);\
            l=datetime(1);\
            m=timestamp(1);\
            n=nanotime(1);\
            o=nanotimestamp(1);\
            p=float(1);\
            q=double(1);\
            r=\"1\";\
            s=uuid(\"5d212a78-cc48-e3b1-4235-b4d91473ee87\");\
            ttt=blob(string[1]);\
            u=table(1 2 3 as col1, `a`b`c as col2);\
            v=arrayVector(1 2 3 , 9 9 9);\
            print(a,b,c,d,ee,f,g,h,i,j,k,l,m,n,o,p,q,r,s,ttt,u,v)\
        "
        result = subprocess.run([sys.executable, '-c',
                                 "import dolphindb as ddb;"
                                 f"conn=ddb.Session('{HOST}', {PORT}, '{USER}', '{PASSWD}');"
                                 f"conn.run(\"\"\"{script}\"\"\")"
                                 ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        assert result.stdout == """1\n1\n1\n1\n1\n1970.01.02\n0000.02M\n00:00:00.001\n00:01m\n00:00:01\n1970.01.01T00:00:01\n1970.01.01T00:00:00.001\n00:00:00.000000001\n1970.01.01T00:00:00.000000001\n1\n1\n1\n5d212a78-cc48-e3b1-4235-b4d91473ee87\n["1"]\ncol1 col2\n---- ----\n1    a   \n2    b   \n3    c   \n\n[[9],[9],[9]]\n"""

    def test_session_disable_print_msg_in_console(self):
        script = "\
            a=int(1);\
            b=bool(1);\
            c=char(1);\
            d=NULL;\
            ee=short(1);\
            f=long(1);\
            g=date(1);\
            h=month(1);\
            i=time(1);\
            j=minute(1);\
            k=second(1);\
            l=datetime(1);\
            m=timestamp(1);\
            n=nanotime(1);\
            o=nanotimestamp(1);\
            p=float(1);\
            q=double(1);\
            r=\"1\";\
            s=uuid(\"5d212a78-cc48-e3b1-4235-b4d91473ee87\");\
            ttt=blob(string[1]);\
            u=table(1 2 3 as col1, `a`b`c as col2);\
            v=arrayVector(1 2 3 , 9 9 9);\
            print(a,b,c,d,ee,f,g,h,i,j,k,l,m,n,o,p,q,r,s,ttt,u,v)"
        result = subprocess.run([sys.executable, '-c',
                                 "import dolphindb as ddb;"
                                 "import asyncio;"
                                 f"conn=ddb.Session('{HOST}', {PORT}, '{USER}', '{PASSWD}',show_output=False);"
                                 f"conn.run(\"\"\"{script}\"\"\")"
                                 ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        assert result.stdout == ""

    def test_session_enable_ssl_download_huge_table(self):
        func_name = inspect.currentframe().f_code.co_name
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, enableSSL=True)
        s = f"""
            db_name = take("/DBA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA/Key1/8", 1000000)
            table_name = take("tablexxxx", 1000000)
            record_amount = rand(100, 1000000)
            disk_usage = rand(100, 1000000)
            share table(db_name,table_name,record_amount,disk_usage) as {func_name}
        """
        conn1.run(s)
        df = conn1.run(f"select * from {func_name}")
        assert df.shape[0] == 1000000
        assert_array_equal(df['db_name'].to_list(), ["/DBA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA/Key1/8"] * 1000000)

    def test_session_enable_ssl_download_huge_array(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, enableSSL=True)
        vec = conn1.run("take('/DBA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA/Key1/8', 3000000)")
        assert_array_equal(vec, ["/DBA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA.DBAA/Key1/8"] * 3000000)

    def test_session_enable_ssl_download_huge_arrayVector(self):
        conn1 = ddb.session(HOST, PORT, USER, PASSWD, enableSSL=True)
        av = conn1.run("""
            val = take(123456, 3000000)
            ind = 1..3000000
            arrayVector(ind, val)
        """)
        for v in av:
            assert v == [123456]

    @pytest.mark.parametrize('_priority', [-1, 'a', 1.1, dict(), list(), tuple(), set()])
    def test_session_run_with_para_priority_exception(self, _priority):
        with pytest.raises(Exception, match="priority must be an integer from 0 to 9"):
            self.conn.run("objs();sleep(2000)", priority=_priority)

    @pytest.mark.parametrize('_parallelism', [-1, 'a', 1.1, dict(), list(), tuple(), set()])
    def test_session_run_with_para_parallelism_exception(self, _parallelism):
        with pytest.raises(Exception, match="parallelism must be an integer greater than 0"):
            self.conn.run("objs();sleep(2000)", parallelism=_parallelism)

    def test_session_run_with_para_priority_parallelism(self):
        def run_and_assert(conn: ddb.session, expect, priority=None, parallelism=None):
            s = f"""
                select priority,parallelism from getConsoleJobs() where sessionId=getCurrentSessionAndUser()[0]
            """
            res = conn.run(s, priority=priority, parallelism=parallelism)
            assert res['priority'].iat[0] == expect[0]
            assert res['parallelism'].iat[0] == expect[1]

        run_and_assert(self.conn, [0, 10], 0, 10)
        run_and_assert(self.conn, [4, 64], None, None)
        run_and_assert(self.conn, [8, 1], 9, 1)

    def test_session_run_fetchSize(self):
        fetchSize = 10000
        blockReader = self.conn.run(f"table(take(1,{fetchSize * 10}) as a)", fetchSize=fetchSize)
        total = 0
        while blockReader.has_next:
            total += len(blockReader.read())
        else:
            blockReader.skip_all()
        assert total == fetchSize * 10

    def test_session_init_script(self):
        script = "sleep(1)"
        self.conn.setInitScript(script)
        assert self.conn.getInitScript() == script

    def test_session_get_session_id(self):
        id, user = self.conn.run('getCurrentSessionAndUser()')[:2]
        assert str(id) == self.conn.getSessionId()
        assert user == USER

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_highAvailability_load_balance(self):
        sites = [f"{HOST_CLUSTER}:{port}" for port in (PORT_DNODE1, PORT_DNODE2, PORT_DNODE3)]
        conn = ddb.Session(HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER)
        connList = [ddb.Session() for i in range(60)]
        for i in connList:
            time.sleep(0.5)
            i.connect(host=HOST_CLUSTER, port=PORT_CONTROLLER, userid=USER_CLUSTER, password=PASSWD_CLUSTER,
                      highAvailability=True,
                      highAvailabilitySites=sites)
        loadDf = conn.run(
            "select (connectionNum + workerNum + executorNum)/3.0 as load from rpc(getControllerAlias(), getClusterPerf) where mode=0")
        assert all(((loadDf - loadDf.mean()).abs() < 0.7)['load'])
        try:
            operateNodes(conn, [f'dnode{PORT_DNODE1}'], "STOP")
            for i in connList:
                time.sleep(0.5)
                assert i.run("true")
        finally:
            operateNodes(conn, [f'dnode{PORT_DNODE1}'], "START")
        # print(conn.run("select site,(connectionNum + workerNum + executorNum)/3.0 as load,connectionNum,workerNum,executorNum from rpc(getControllerAlias(), getClusterPerf) where mode=0"))
        # conn.run(f"stopDataNode(['dnode{PORT_DNODE2}'])")
        # for i in connList:
        #     time.sleep(1)
        #     assert i.run("true")
        # conn.run(f"startDataNode(['dnode{PORT_DNODE2}'])")
        # time.sleep(3)
        # print(conn.run("select site,(connectionNum + workerNum + executorNum)/3.0 as load,connectionNum,workerNum,executorNum from rpc(getControllerAlias(), getClusterPerf) where mode=0"))
        #
        # conn.run(f"stopDataNode(['dnode{PORT_DNODE3}'])")
        # for i in connList:
        #     time.sleep(1)
        #     assert i.run("true")
        # conn.run(f"startDataNode(['dnode{PORT_DNODE3}'])")
        # time.sleep(3)
        # print(conn.run("select site,(connectionNum + workerNum + executorNum)/3.0 as load,connectionNum,workerNum,executorNum from rpc(getControllerAlias(), getClusterPerf) where mode=0"))
        for i in connList:
            i.close()

    def test_session_sqlStd(self):
        conn_ddb = ddb.Session(HOST, PORT, USER, PASSWD, sqlStd=keys.SqlStd.DolphinDB)
        conn_oracle = ddb.Session(HOST, PORT, USER, PASSWD, sqlStd=keys.SqlStd.Oracle)
        conn_mysql = ddb.Session(HOST, PORT, USER, PASSWD, sqlStd=keys.SqlStd.MySQL)
        with pytest.raises(RuntimeError):
            conn_ddb.run("sysdate()")
        conn_oracle.run("sysdate()")
        conn_mysql.run("sysdate()")

    def test_session_tryReconnectNums_conn(self):
        n = 3
        result = subprocess.run([sys.executable, '-c',
                                 "import dolphindb as ddb;"
                                 "conn=ddb.Session();"
                                 f"res=conn.connect('{HOST}', 56789, '{USER}', '{PASSWD}', reconnect=True, tryReconnectNums={n});"
                                 f"assert not res;"
                                 ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        assert result.stdout.count("Failed to connect") == n
        assert f"Connect to {HOST}:56789 failed after {n} reconnect attempts." in result.stdout

    def test_session_tryReconnectNums_run(self):
        n = 3
        result = subprocess.run([sys.executable, '-c',
                                 "import dolphindb as ddb;"
                                 "conn=ddb.Session();"
                                 f"res=conn.connect('{HOST}', 56789, '{USER}', '{PASSWD}', reconnect=True, tryReconnectNums={n});"
                                 "assert not res;"
                                 "conn.run('1+1');"
                                 ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        assert result.stdout.count("Failed to connect") == n * 2
        assert f"Connect to {HOST}:56789 failed after {n} reconnect attempts." in result.stdout

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_highAvailability_tryReconnectNums_conn(self):
        conn = ddb.Session(HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER)
        n = 3
        try:
            operateNodes(conn, [f'dnode{PORT_DNODE1}', f'dnode{PORT_DNODE2}', f'dnode{PORT_DNODE3}'], "STOP")
            result = subprocess.run([sys.executable, '-c',
                                     "import dolphindb as ddb;"
                                     "conn_=ddb.Session();"
                                     f"conn_.connect('{HOST_CLUSTER}',{PORT_DNODE1},'{USER_CLUSTER}','{PASSWD_CLUSTER}', highAvailability=True, highAvailabilitySites=['{HOST_CLUSTER}:{PORT_DNODE1}','{HOST_CLUSTER}:{PORT_DNODE2}','{HOST_CLUSTER}:{PORT_DNODE3}'], tryReconnectNums={n});"
                                     ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        finally:
            operateNodes(conn, [f'dnode{PORT_DNODE1}', f'dnode{PORT_DNODE2}', f'dnode{PORT_DNODE3}'], "START")
        assert result.stdout.count("Failed to connect") + result.stdout.count("DataNodeNotAvail") == n * 3
        assert f"Connect failed after {n} reconnect attempts for every node in high availability sites." in result.stdout

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_highAvailability_tryReconnectNums_run(self):
        conn = ddb.Session(HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER)
        n = 3
        try:
            result = subprocess.run([sys.executable, '-c',
                                     "import dolphindb as ddb;"
                                     "from basic_testing.utils import operateNodes;"
                                     f"conn=ddb.Session('{HOST_CLUSTER}',{PORT_CONTROLLER},'{USER_CLUSTER}','{PASSWD_CLUSTER}');"
                                     "conn_=ddb.Session();"
                                     f"conn_.connect('{HOST_CLUSTER}',{PORT_DNODE1},'{USER_CLUSTER}','{PASSWD_CLUSTER}', highAvailability=True, highAvailabilitySites=['{HOST_CLUSTER}:{PORT_DNODE1}','{HOST_CLUSTER}:{PORT_DNODE2}','{HOST_CLUSTER}:{PORT_DNODE3}'], tryReconnectNums={n});"
                                     f"""operateNodes(conn,['dnode{PORT_DNODE1}','dnode{PORT_DNODE2}','dnode{PORT_DNODE3}'],'STOP');"""
                                     "conn_.run('true');"
                                     ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        finally:
            operateNodes(conn, [f'dnode{PORT_DNODE1}', f'dnode{PORT_DNODE2}', f'dnode{PORT_DNODE3}'], "START")
        assert result.stdout.count("Failed to connect") + result.stdout.count("DataNodeNotAvail") == n * 3
        assert f"Connect to nodes failed after {n} reconnect attempts." in result.stderr

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_highAvailability_tryReconnectSuccess(self):
        conn = ddb.Session(HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER)
        n = 1
        try:
            result = subprocess.run([sys.executable, '-c',
                                     "import dolphindb as ddb;"
                                     "from basic_testing.utils import operateNodes;"
                                     f"conn=ddb.Session('{HOST_CLUSTER}',{PORT_CONTROLLER},'{USER_CLUSTER}','{PASSWD_CLUSTER}');"
                                     "conn_=ddb.Session();"
                                     f"conn_.connect('{HOST_CLUSTER}',{PORT_DNODE1},'{USER_CLUSTER}','{PASSWD_CLUSTER}', highAvailability=True, highAvailabilitySites=['{HOST_CLUSTER}:{PORT_DNODE1}','{HOST_CLUSTER}:{PORT_DNODE2}','{HOST_CLUSTER}:{PORT_DNODE3}'], tryReconnectNums={n});"
                                     f"""operateNodes(conn,['dnode'+str(conn_.port)],'STOP');"""
                                     "conn_.run('true');"
                                     ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding='utf-8')
        finally:
            operateNodes(conn, [f'dnode{PORT_DNODE1}', f'dnode{PORT_DNODE2}', f'dnode{PORT_DNODE3}'], "START")
        assert f"Warn: Reconnect to {HOST_CLUSTER}" in result.stdout

    def test_session_readTimeout(self):
        conn = ddb.Session()
        conn.connect(HOST, PORT, USER, PASSWD, readTimeout=3)
        assert conn.run('true')
        start = time.time()
        with pytest.raises(RuntimeError):
            conn.run('sleep(5000);true')
        assert time.time() - start > 3

    @pytest.mark.skip()
    def test_session_writeTimeout(self):
        conn = ddb.Session()
        conn.connect(HOST, PORT, USER, PASSWD, writeTimeout=1)
        print(os.system("tc qdisc add dev eno1 root netem delay 1000ms 20ms"))
        try:
            start = time.time()
            conn.run("all",conn.run("table(1..100000000 as a)"))
        except Exception as e:
            print(time.time()-start)
        os.system("tc qdisc del dev eno1 root")
        assert 1 < time.time() - start < 1.5

    def test_session_netTimeout_default(self):
        conn = ddb.Session()
        start = time.time()
        conn.connect("192.168.0.55", 1234, USER, PASSWD)
        assert 3 < time.time() - start < 3.5

    def test_session_netTimeout_0(self):
        conn = ddb.Session()
        start = time.time()
        conn.connect("192.168.0.55", 1234, USER, PASSWD, netTimeout=timedelta(0))
        assert 3 < time.time() - start < 3.5

    @pytest.mark.skip()
    def test_session_netTimeout_1(self):
        conn = ddb.Session()
        start = time.time()
        conn.connect("192.168.0.69", 8800, USER, PASSWD, netTimeout=timedelta(seconds=1))
        print(os.system("tc qdisc add dev eno1 root netem delay 1000ms 20ms"))
        try:
            start = time.time()
            conn.run("all",conn.run("table(1..100000000 as a)"))
        except Exception as e:
            print(str(e))
            print(time.time()-start)
        os.system("tc qdisc del dev eno1 root")
        assert 1 < time.time() - start < 1.5

    @pytest.mark.skip()
    def test_session_set_netTimeout_1(self):
        conn = ddb.Session()
        start = time.time()
        conn.setTimeout(1)
        conn.connect("192.168.0.69", 8800, USER, PASSWD)
        print(os.system("tc qdisc add dev eno1 root netem delay 1000ms 20ms"))
        try:
            start = time.time()
            conn.run("all",conn.run("table(1..100000000 as a)"))
        except Exception as e:
            print(str(e))
            print(time.time()-start)
        os.system("tc qdisc del dev eno1 root")
        assert 1 < time.time() - start < 1.5

    def test_session_timeout_default(self):
        conn = ddb.Session()
        conn.connect(HOST, PORT, USER, PASSWD)
        conn.run("sleep(1000)")

    def test_session_timeout_3(self):
        conn = ddb.Session()
        conn.connect(HOST, PORT, USER, PASSWD, timeout=timedelta(seconds=3))
        assert conn.run("sleep(1000);true")
        start = time.time()
        with pytest.raises(RuntimeError):
            conn.run("sleep(5000)")
        assert 3 < time.time() - start < 3.5

    @pytest.mark.parametrize("script", ["1", "[1]", "1..6$2:3", "set(1..3)", "dict(1..3,1..3)", "x=1"],
                             ids=["scalar", "vector", "matrix", "set", "dictionary", "no_return"])
    def test_session_run_with_table_schema_not_table(self, script):
        conn = ddb.Session(HOST, PORT, USER, PASSWD)
        result = conn._run_with_table_schema(script)
        assert result[1] is None

    def test_session_run_with_table_schema_table(self):
        conn = ddb.Session(HOST, PORT, USER, PASSWD)
        result = conn._run_with_table_schema("""
            table(
                array(BOOL) as bool,
                array(CHAR) as char,
                array(SHORT) as short,
                array(INT) as int,
                array(LONG) as long,
                array(DATE) as date,
                array(MONTH) as month,
                array(TIME) as time,
                array(MINUTE) as minute,
                array(SECOND) as second,
                array(DATETIME) as datetime,
                array(TIMESTAMP) as timestamp,
                array(NANOTIME) as nanotime,
                array(NANOTIMESTAMP) as nanotimestamp,
                array(FLOAT) as float,
                array(DOUBLE) as double,
                array(STRING) as string,
                array(UUID) as uuid,
                array(DATEHOUR) as datehour,
                array(IPADDR) as ipaddr,
                array(INT128) as int128,
                array(BLOB) as blob,
                array(DECIMAL32(2)) as decimal32,
                array(DECIMAL64(3)) as decimal64,
                array(DECIMAL128(4)) as decimal128,
                array(ANY) as any,
                array(BOOL[]) as bool_av,
                array(CHAR[]) as char_av,
                array(SHORT[]) as short_av,
                array(INT[]) as int_av,
                array(LONG[]) as long_av,
                array(DATE[]) as date_av,
                array(MONTH[]) as month_av,
                array(TIME[]) as time_av,
                array(MINUTE[]) as minute_av,
                array(SECOND[]) as second_av,
                array(DATETIME[]) as datetime_av,
                array(TIMESTAMP[]) as timestamp_av,
                array(NANOTIME[]) as nanotime_av,
                array(NANOTIMESTAMP[]) as nanotimestamp_av,
                array(FLOAT[]) as float_av,
                array(DOUBLE[]) as double_av,
                array(UUID[]) as uuid_av,
                array(DATEHOUR[]) as datehour_av,
                array(IPADDR[]) as ipaddr_av,
                array(INT128[]) as int128_av,
                array(DECIMAL32(2)[]) as decimal32_av,
                array(DECIMAL64(3)[]) as decimal64_av,
                array(DECIMAL128(4)[]) as decimal128_av
            )
        """)
        assert result[-1]['bool'] == ('BOOL', None)
        assert result[-1]['char'] == ('CHAR', None)
        assert result[-1]['short'] == ('SHORT', None)
        assert result[-1]['int'] == ('INT', None)
        assert result[-1]['long'] == ('LONG', None)
        assert result[-1]['date'] == ('DATE', None)
        assert result[-1]['month'] == ('MONTH', None)
        assert result[-1]['time'] == ('TIME', None)
        assert result[-1]['minute'] == ('MINUTE', None)
        assert result[-1]['second'] == ('SECOND', None)
        assert result[-1]['datetime'] == ('DATETIME', None)
        assert result[-1]['timestamp'] == ('TIMESTAMP', None)
        assert result[-1]['nanotime'] == ('NANOTIME', None)
        assert result[-1]['nanotimestamp'] == ('NANOTIMESTAMP', None)
        assert result[-1]['float'] == ('FLOAT', None)
        assert result[-1]['double'] == ('DOUBLE', None)
        assert result[-1]['string'] == ('STRING', None)
        assert result[-1]['uuid'] == ('UUID', None)
        assert result[-1]['datehour'] == ('DATEHOUR', None)
        assert result[-1]['ipaddr'] == ('IPADDR', None)
        assert result[-1]['int128'] == ('INT128', None)
        assert result[-1]['blob'] == ('BLOB', None)
        assert result[-1]['decimal32'] == ('DECIMAL32', 2)
        assert result[-1]['decimal64'] == ('DECIMAL64', 3)
        assert result[-1]['decimal128'] == ('DECIMAL128', 4)
        assert result[-1]['any'] == ('ANY', None)
        assert result[-1]['bool_av'] == ('BOOL[]', None)
        assert result[-1]['char_av'] == ('CHAR[]', None)
        assert result[-1]['short_av'] == ('SHORT[]', None)
        assert result[-1]['int_av'] == ('INT[]', None)
        assert result[-1]['long_av'] == ('LONG[]', None)
        assert result[-1]['date_av'] == ('DATE[]', None)
        assert result[-1]['month_av'] == ('MONTH[]', None)
        assert result[-1]['time_av'] == ('TIME[]', None)
        assert result[-1]['minute_av'] == ('MINUTE[]', None)
        assert result[-1]['second_av'] == ('SECOND[]', None)
        assert result[-1]['datetime_av'] == ('DATETIME[]', None)
        assert result[-1]['timestamp_av'] == ('TIMESTAMP[]', None)
        assert result[-1]['nanotime_av'] == ('NANOTIME[]', None)
        assert result[-1]['nanotimestamp_av'] == ('NANOTIMESTAMP[]', None)
        assert result[-1]['float_av'] == ('FLOAT[]', None)
        assert result[-1]['double_av'] == ('DOUBLE[]', None)
        assert result[-1]['uuid_av'] == ('UUID[]', None)
        assert result[-1]['datehour_av'] == ('DATEHOUR[]', None)
        assert result[-1]['ipaddr_av'] == ('IPADDR[]', None)
        assert result[-1]['int128_av'] == ('INT128[]', None)
        assert result[-1]['decimal32_av'] == ('DECIMAL32[]', 2)
        assert result[-1]['decimal64_av'] == ('DECIMAL64[]', 3)
        assert result[-1]['decimal128_av'] == ('DECIMAL128[]', 4)

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_highAvailability_tryReconnectNums_1(self):
        n = 1
        conn = ddb.Session()
        haSites = [f"{HOST_CLUSTER}:{PORT_DNODE3}"]
        result = conn.connect(HOST_CLUSTER, PORT_DNODE1, USER_CLUSTER, PASSWD_CLUSTER, "",
                              highAvailability=True, highAvailabilitySites=haSites, tryReconnectNums=n)
        assert result

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_change_conn(self):
        conn_ctl = ddb.Session(HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER)
        conn = ddb.Session()
        conn.connect(HOST_CLUSTER, PORT_DNODE1, USER_CLUSTER, PASSWD_CLUSTER, highAvailability=True,
                     highAvailabilitySites=[f'{HOST_CLUSTER}:{PORT_DNODE1}', f'{HOST_CLUSTER}:{PORT_DNODE2}',
                                            f'{HOST_CLUSTER}:{PORT_DNODE3}'])
        assert conn.session_id == str(conn.call("getCurrentSessionAndUser")[0])
        assert conn.host == HOST_CLUSTER
        assert conn.port == conn.call("getNodePort")
        try:
            operateNodes(conn_ctl, [f"{conn.host}:{conn.port}"], "STOP")
            assert conn.run("true")
            assert conn.session_id == str(conn.call("getCurrentSessionAndUser")[0])
            assert conn.host == HOST_CLUSTER
            assert conn.port == conn.call("getNodePort")
            operateNodes(conn_ctl, [f"{conn.host}:{conn.port}"], "STOP")
            assert conn.run("true")
            assert conn.session_id == str(conn.call("getCurrentSessionAndUser")[0])
            assert conn.host == HOST_CLUSTER
            assert conn.port == conn.call("getNodePort")
        finally:
            operateNodes(conn_ctl, [f'dnode{PORT_DNODE1}', f'dnode{PORT_DNODE2}', f'dnode{PORT_DNODE3}'], "START")

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_haMvccTable_on_leader(self):
        func_name = inspect.currentframe().f_code.co_name
        conn = ddb.DBConnection()
        conn.connect(HOST_CLUSTER, PORT_DNODE1, USER_CLUSTER, PASSWD_CLUSTER)
        leader = conn.exec(f"""
            rtn=""
            for (i in 1:20){{
                try{{
                    rtn=getHaMvccLeader({HA_MVCC_GROUP_ID})
                }}catch(ex){{
                    sleep(500)
                    continue
                }}
                break
            }}
            rtn
        """)
        leader_port = conn.exec(f"exec port from rpc(getControllerAlias(), getClusterPerf) where name=\"{leader}\"")[0]
        conn_leader = ddb.DBConnection()
        conn_leader.connect(HOST_CLUSTER, leader_port, USER_CLUSTER, PASSWD_CLUSTER)
        conn_leader.exec(f"""
            try{{dropHaMvccTable("{func_name}")}}catch(ex){{}}
            haMvccTable(1:0, table(array(INT) as a), "{func_name}", {HA_MVCC_GROUP_ID})
        """)
        for i in range(100):
            conn_leader.call(f"tableInsert{{loadHaMvccTable(\"{func_name}\")}}", i)
        assert conn_leader.exec(f"each(eqObj, (select * from loadHaMvccTable(\"{func_name}\")).values(), table(0..99 as a).values()).all()")

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_session_haMvccTable_on_follower(self):
        func_name = inspect.currentframe().f_code.co_name
        conn = ddb.DBConnection()
        conn.connect(HOST_CLUSTER, PORT_DNODE1, USER_CLUSTER, PASSWD_CLUSTER)
        leader = conn.exec(f"""
            rtn=""
            for (i in 1:20){{
                try{{
                    rtn=getHaMvccLeader({HA_MVCC_GROUP_ID})
                }}catch(ex){{
                    sleep(500)
                    continue
                }}
                break
            }}
            rtn
        """)
        follower_port = conn.exec(f"exec port from rpc(getControllerAlias(), getClusterPerf) where name in (exec sites[0] from getHaMvccRaftGroups() where id=={HA_MVCC_GROUP_ID}).split(\",\") and name!=\"{leader}\"")[0]
        conn_follower = ddb.DBConnection()
        conn_follower.connect(HOST_CLUSTER, follower_port, USER_CLUSTER, PASSWD_CLUSTER, enable_high_availability=True, high_availability_sites=[f"{HOST_CLUSTER}:{PORT_DNODE1}",f"{HOST_CLUSTER}:{PORT_DNODE2}",f"{HOST_CLUSTER}:{PORT_DNODE3}"])
        conn_follower.exec(f"""
            try{{dropHaMvccTable("{func_name}")}}catch(ex){{}}
            haMvccTable(1:0, table(array(INT) as a), "{func_name}", {HA_MVCC_GROUP_ID})
        """)
        for i in range(100):
            conn_follower.call(f"tableInsert{{loadHaMvccTable(\"{func_name}\")}}", i)
        assert conn_follower.exec(f"each(eqObj, (select * from loadHaMvccTable(\"{func_name}\")).values(), table(0..99 as a).values()).all()")

    def test_session_run_arrayVectorToColumns(self):
        conn=ddb.Session(HOST,PORT,USER,PASSWD)
        result = conn.run("table(1..3 as a,array(INT[]).append!([[1,2,3],[4,5,6],[7,8,9]]) as b)", arrayVectorToColumns=True)
        except_ = conn.run("table(1..3 as a,[1,4,7] as b1,[2,5,8] as b2,[3,6,9] as b3)")
        assert equalPlus(result,except_)
class TestSessionRunCompress:

    def test_session_run_compress_accepts_tri_state(self):
        conn = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            for value in (None, True, False):
                kwargs = {} if value is None else {"compress": value}
                assert conn.run("1+1", **kwargs) == 2
                df = conn.run("table(1..10 as a)", **kwargs)
                assert len(df) == 10

            df = conn.run(BIG_COMPRESSIBLE_SCRIPT, compress=True)
            assert df["b"].nunique() == 1
            assert len(df) == 200000
            assert df.iloc[0].tolist() == [1, "abcdefgh"]
            assert df.iloc[-1].tolist() == [1, "abcdefgh"]
        finally:
            conn.close()

    def test_session_run_compress_none_keeps_connection_level_behavior(self, proxy):
        for conn_level in (False, True):
            conn = ddb.Session("127.0.0.1", proxy.port, USER, PASSWD, compress=conn_level)
            conn.run(BIG_COMPRESSIBLE_SCRIPT)
            time.sleep(0.2)
            try:
                _n1, inherited = measure_down_bytes(
                    proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw))
                time.sleep(0.2)

                _n2, explicit = measure_down_bytes(
                    proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, compress=conn_level))
                assert inherited == explicit, (
                        "连接级 compress=%s 时，不传 compress 的传输量(%d)应与显式传 %s(%d) 一致"
                        % (conn_level, inherited, conn_level, explicit)
                )
            finally:
                conn.close()

    def test_session_run_compress_changes_transfer_volume(self, proxy):
        conn = ddb.Session("127.0.0.1", proxy.port, USER, PASSWD)
        conn.run(BIG_COMPRESSIBLE_SCRIPT)
        time.sleep(0.2)
        try:
            rows_off, bytes_off = measure_down_bytes(
                proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw), compress=False)
            rows_on, bytes_on = measure_down_bytes(
                proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw), compress=True)

            assert rows_off == rows_on == 200000
            assert bytes_off > 500_000, "未压缩传输量异常偏小: %d" % bytes_off
            assert bytes_on < bytes_off * 0.5, (
                "compress=True 的传输量(%d)没有明显小于 compress=False(%d)，"
                "按次压缩可能未生效" % (bytes_on, bytes_off)
            )
        finally:
            conn.close()

    def test_session_run_compress_overrides_connection_level(self, proxy):
        conn = ddb.Session("127.0.0.1", proxy.port, USER, PASSWD, compress=True)
        conn.run(BIG_COMPRESSIBLE_SCRIPT)
        time.sleep(0.2)
        try:
            _r1, inherit = measure_down_bytes(
                proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw))
            _r2, forced_off = measure_down_bytes(
                proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw), compress=False)
            assert inherit < forced_off * 0.5, (
                "连接级 compress=True 时继承传输量(%d)应远小于按次 False(%d)"
                % (inherit, forced_off)
            )
        finally:
            conn.close()

    def test_session_run_compress_switch_repeatedly(self, proxy):
        conn = ddb.Session("127.0.0.1", proxy.port, USER, PASSWD)
        conn.run(BIG_COMPRESSIBLE_SCRIPT)
        time.sleep(0.2)
        try:
            on_bytes, off_bytes = [], []
            for _ in range(3):
                _n, b = measure_down_bytes(
                    proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw), compress=True)
                on_bytes.append(b)
                _n, b = measure_down_bytes(
                    proxy, lambda kw: conn.run(BIG_COMPRESSIBLE_SCRIPT, **kw), compress=False)
                off_bytes.append(b)

            assert max(on_bytes) < min(off_bytes) * 0.5, (
                "反复切换后压缩效果不稳定: on=%r off=%r" % (on_bytes, off_bytes)
            )
        finally:
            conn.close()

    def test_session_run_compress_rejects_non_bool(self):
        conn = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            with pytest.raises(TypeError, match="compress must be None, True or False"):
                conn.run("1+1", compress="yes")
        finally:
            conn.close()

    def test_session_run_compress_arrow_protocol_rejects_true(self):
        conn = ddb.Session(HOST, PORT, USER, PASSWD, protocol="arrow")
        try:
            assert conn.run("1+1", compress=False) == 2
            assert conn.run("1+1") == 2
            with pytest.raises(ValueError, match="Arrow protocol does not support compression"):
                conn.run("1+1", compress=True)
            assert conn.run("1+1") == 2
        finally:
            conn.close()

CR_RECOVERY_KEYWORD = "Chunk resolution recovery"
CR_RECOVERY_WINDOW_MS = 40000
CR_WINDOW_SLACK_MS = 15000
CR_GIL_BLOCK_MAX_S = 5.0
CR_GIL_RETRY_START_WAIT_S = 10.0
CR_CLOSE_INTERRUPT_MAX_S = 3.0
CR_CLOSE_TRIGGER_DELAY_S = 2.0
CR_DFS_DB = "dfs://apy2078_retry"
CR_DFS_TBL = "pt"
CR_WRITE_DB = "dfs://apy2078_write"
CR_WRITE_TBL = "pt"


class ChunkResolutionRecoverySink(Sink):
    def __init__(self):
        self.name_ = "apy2078_recovery_sink"
        super().__init__(self.name_)
        self.lines = []
        self._lock = threading.Lock()

    def handle(self, msg):
        if CR_RECOVERY_KEYWORD in msg.log:
            with self._lock:
                self.lines.append(msg.log)

    def snapshot(self):
        with self._lock:
            return list(self.lines)

    def clear(self):
        with self._lock:
            self.lines.clear()

    def started(self):
        return [l for l in self.snapshot() if "recovery started" in l]

    def succeeded(self):
        return [l for l in self.snapshot() if "recovery succeeded" in l]

    def stopped(self):
        return [l for l in self.snapshot() if "recovery stopped" in l]

    def elapsed_ms(self):
        values = []
        for line in self.snapshot():
            m = re.search(r"elapsed=(\d+)ms", line)
            if m:
                values.append(int(m.group(1)))
        return values


@pytest.fixture
def cr_recovery_log():
    logger = ddb.logger.default_logger
    old_level = logger.min_level
    logger.min_level = ddb.logger.Level.INFO
    sink = ChunkResolutionRecoverySink()
    logger.add_sink(sink)
    try:
        yield sink
    finally:
        try:
            logger.remove_sink(sink.name_)
        finally:
            logger.min_level = old_level


def cr_session(reconnect=True):
    conn = ddb.Session()
    conn.connect(HOST, PORT, USER, PASSWD, reconnect=reconnect)
    return conn


def cr_ha_session():
    sites = [f"{HOST_CLUSTER}:{p}" for p in (PORT_DNODE1, PORT_DNODE2, PORT_DNODE3)]
    conn = ddb.Session()
    conn.connect(HOST_CLUSTER, PORT_CONTROLLER, USER_CLUSTER, PASSWD_CLUSTER,
                 highAvailability=True, highAvailabilitySites=sites,
                 reconnect=True)
    return conn


def cr_counter_script(var, fail_times):
    return ('%s = %s + 1; '
            'if(%s <= %d) makeExceptionResponse("ChunkResolutionException", "apy2078"); '
            '%s' % (var, var, var, fail_times, var))


def cr_always_fail_script(var):
    return ('%s = %s + 1; '
            'makeExceptionResponse("ChunkResolutionException", "apy2078"); '
            '%s' % (var, var, var))


def _wait_until(predicate, timeout_s, interval=0.05):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class TestSessionChunkResolution:
    def _cr_prepare_write(self, admin):
        admin.run("""
            if(existsDatabase("%s")){dropDatabase("%s")}
            db = database("%s", VALUE, 1..10)
            t = table(100:0, [`id, `v], [INT, INT])
            db.createPartitionedTable(t, `%s, `id)
        """ % (CR_WRITE_DB, CR_WRITE_DB, CR_WRITE_DB, CR_WRITE_TBL))

    def _cr_count_write(self, conn):
        return int(conn.run('exec count(*) from loadTable("%s", `%s)' % (CR_WRITE_DB, CR_WRITE_TBL)))

    def test_dfs_read_write_with_reconnect(self):
        admin = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            admin.run("""
                if(existsDatabase("%s")){dropDatabase("%s")}
                db = database("%s", VALUE, 1..10)
                t = table(100:0, [`id, `v], [INT, INT])
                db.createPartitionedTable(t, `%s, `id)
                pt = loadTable("%s", `%s)
                for(i in 1..10){
                    pt.append!(table(take(i, 2000) as id, 1..2000 as v))
                }
            """ % (CR_DFS_DB, CR_DFS_DB, CR_DFS_DB, CR_DFS_TBL, CR_DFS_DB, CR_DFS_TBL))
            expected = int(admin.run(
                'exec sum(v) from loadTable("%s", `%s)' % (CR_DFS_DB, CR_DFS_TBL)))
        finally:
            admin.close()

        conn = cr_session(reconnect=True)
        try:
            got = int(conn.run('exec sum(v) from loadTable("%s", `%s)' % (CR_DFS_DB, CR_DFS_TBL)))
            rows = int(conn.run('exec count(*) from loadTable("%s", `%s)' % (CR_DFS_DB, CR_DFS_TBL)))
            assert rows == 20000, "行数不符：%d" % rows
            assert got == expected, "sum(v) 不符：期望 %d，实际 %d" % (expected, got)
            assert conn.run("add", 1, 2) == 3
        finally:
            conn.close()
            admin = ddb.Session(HOST, PORT, USER, PASSWD)
            try:
                admin.run('if(existsDatabase("%s")){dropDatabase("%s")}' % (CR_DFS_DB, CR_DFS_DB))
            finally:
                admin.close()

    def test_chunk_resolution_retry_succeeds(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_retry_cnt = 0")
            sid_before = conn.getSessionId()
            cr_recovery_log.clear()

            start = time.time()
            result = conn.run(cr_counter_script("cr_retry_cnt", 2))
            cost_ms = (time.time() - start) * 1000

            assert result == 3, "重试后应返回第 3 次的结果，实际 %r" % (result,)
            assert conn.getSessionId() == sid_before, "重试应复用同一连接，session id 发生变化"
            assert cost_ms < CR_RECOVERY_WINDOW_MS + CR_WINDOW_SLACK_MS, (
                "重试耗时 %.0fms 超出 40s 恢复窗口" % cost_ms)

            assert cr_recovery_log.started(), "未记录 recovery started，重试路径未触发"
            assert cr_recovery_log.succeeded(), (
                "重试成功后应记录 recovery succeeded，实际日志: %r"
                % (cr_recovery_log.snapshot()[:3],))
            elapsed = cr_recovery_log.elapsed_ms()
            assert len(elapsed) == 1, "succeeded 日志应带且仅带一个 elapsed 字段，实际解析到: %r" % elapsed
            assert max(elapsed) <= CR_RECOVERY_WINDOW_MS + CR_WINDOW_SLACK_MS
            assert len(cr_recovery_log.started()) == 1, "单次请求的 recovery started 应只有一次"
            assert len(cr_recovery_log.succeeded()) == 1, "单次请求成功应只记录一次 succeeded"
        finally:
            conn.close()

    def test_chunk_resolution_retry_on_function_call(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("""
                if(`cr_state in objs(true)['name']) undef(`cr_state, SHARED)
                share table(1:0, [`c], [INT]) as cr_state
                insert into cr_state values(0)
                def cr_inject_func(){
                    update cr_state set c = c + 1
                    n = exec c from cr_state
                    if(n <= 1) makeExceptionResponse("ChunkResolutionException", "apy2078")
                    return n
                }
            """)
            cr_recovery_log.clear()
            result = conn.call("cr_inject_func")
            assert int(result[0]) == 2, "函数调用路径未按预期重试，返回 %r" % (result,)
            assert cr_recovery_log.started(), "函数调用路径未出现 recovery started 日志"
            assert cr_recovery_log.succeeded(), "函数调用路径未出现 recovery succeeded 日志"
            assert int(conn.run("exec c from cr_state")[0]) == 2
        finally:
            try:
                conn.run("if(`cr_state in objs(true)['name']) undef(`cr_state, SHARED)")
            except Exception:
                pass
            conn.close()

    def test_chunk_resolution_retry_on_function_args(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("""
                if(`cr_args_state in objs(true)['name']) undef(`cr_args_state, SHARED)
                share table(1:0, [`c], [INT]) as cr_args_state
                insert into cr_args_state values(0)
                def cr_args_func(x){
                    update cr_args_state set c = c + 1
                    n = exec first(c) from cr_args_state
                    if(n <= 2) makeExceptionResponse("ChunkResolutionException", "apy2078")
                    return n + x
                }
            """)
            cr_recovery_log.clear()
            result = conn.run("cr_args_func", 100)
            assert int(result) == 103, "run(func, args) 路径未按预期重试，返回 %r" % (result,)
            assert cr_recovery_log.started(), "run(func, args) 路径未出现 recovery started 日志"
            assert cr_recovery_log.succeeded(), "run(func, args) 路径未出现 recovery succeeded 日志"
            assert int(conn.run("exec first(c) from cr_args_state")) == 3
        finally:
            try:
                conn.run("if(`cr_args_state in objs(true)['name']) undef(`cr_args_state, SHARED)")
            except Exception:
                pass
            conn.close()

    def test_chunk_resolution_retry_with_compress(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_compress_cnt = 0")
            cr_recovery_log.clear()
            result = conn.run(cr_counter_script("cr_compress_cnt", 2), compress=True)
            assert result == 3, "compress=True 下重试应返回 3，实际 %r" % (result,)
            assert cr_recovery_log.started(), "compress=True 下未出现 recovery started 日志"
            assert cr_recovery_log.succeeded(), "compress=True 下未出现 recovery succeeded 日志"
        finally:
            conn.close()

    def test_chunk_resolution_retry_is_bounded_and_rethrows_original(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_always_cnt = 0")
            cr_recovery_log.clear()
            start = time.time()
            with pytest.raises(RuntimeError) as ei:
                conn.run(cr_always_fail_script("cr_always_cnt"))
            cost_ms = (time.time() - start) * 1000

            assert cost_ms >= CR_RECOVERY_WINDOW_MS * 0.8, (
                "仅重试 %.0fms 就放弃，明显短于 40s 恢复窗口" % cost_ms)
            assert cost_ms <= CR_RECOVERY_WINDOW_MS + CR_WINDOW_SLACK_MS, (
                "重试 %.0fms 才放弃，超出 40s 恢复窗口（疑似无界重试）" % cost_ms)

            attempts = int(conn.run("cr_always_cnt"))
            assert attempts > 10, (
                "40s 窗口内仅重放 %d 次，退避/重试节奏异常（预期 >10）" % attempts)

            msg = str(ei.value)
            assert "ChunkResolutionException" in msg, (
                "异常消息应保留 ChunkResolutionException tag，实际: %r" % msg)
            assert "apy2078" in msg, "异常消息丢失了注入的原始内容: %r" % msg

            started_logs = cr_recovery_log.started()
            assert len(started_logs) == 1, "重试期间 started 日志应且仅应记录一次，实际: %d" % len(started_logs)
            assert not cr_recovery_log.succeeded(), "窗口耗尽失败时不应出现 succeeded 日志"

            stopped = cr_recovery_log.stopped()
            assert stopped, "窗口耗尽后应记录 recovery stopped"
            assert any("recovery window reached" in l for l in stopped), (
                "stopped 日志应说明恢复窗口耗尽，实际: %r" % (stopped[:1],))
        finally:
            conn.close()

    def test_no_retry_without_reconnect(self, cr_recovery_log):
        conn = cr_session(reconnect=False)
        try:
            conn.run("cr_noretry_cnt = 0")
            cr_recovery_log.clear()
            start = time.time()
            with pytest.raises(Exception, match="ChunkResolutionException"):
                conn.run(cr_counter_script("cr_noretry_cnt", 2))
            cost_ms = (time.time() - start) * 1000

            assert cost_ms < 5000, (
                "reconnect=False 时耗时 %.0fms，不应进入 resolution 重试" % cost_ms)
            assert len(cr_recovery_log.started()) == 0
            assert len(cr_recovery_log.succeeded()) == 0
            assert not cr_recovery_log.snapshot(), (
                "reconnect=False 不应出现 recovery 日志，实际: %r"
                % (cr_recovery_log.snapshot()[:2],))
        finally:
            conn.close()

    def test_business_error_not_retried(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            cr_recovery_log.clear()
            start = time.time()
            with pytest.raises(RuntimeError):
                conn.run('select * from loadTable("dfs://apy2078_not_exist_db", `not_exist_tbl)')
            cost = time.time() - start
            assert cost < 5, (
                "普通业务错误耗时 %.1fs，疑似被重试/退避逻辑拖慢（应快速失败）" % cost)
            assert not cr_recovery_log.started(), (
                "非 ChunkResolutionException 错误不应触发 resolution 重试，实际日志: %r"
                % (cr_recovery_log.snapshot()[:3],))
        finally:
            conn.close()

    def test_retry_does_not_block_python_threads(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_gil_cnt = 0")
            cr_recovery_log.clear()

            retry_done = threading.Event()
            retry_error = {}

            def retry_job():
                try:
                    conn.run(cr_always_fail_script("cr_gil_cnt"))
                except Exception as e:
                    retry_error["exc"] = e
                finally:
                    retry_done.set()

            t = threading.Thread(target=retry_job, name="cr-retry-job")
            t.start()
            assert _wait_until(lambda: len(cr_recovery_log.started()) > 0,
                               CR_GIL_RETRY_START_WAIT_S), \
                "重试线程未进入 recovery 窗口，无法验证 GIL 释放: %r" % (
                    cr_recovery_log.snapshot()[:3],)

            start = time.time()
            acc = 0
            for i in range(200000):
                acc += i
            pure_python_cost = time.time() - start
            assert acc > 0
            assert pure_python_cost < CR_GIL_BLOCK_MAX_S, (
                "重试窗口内纯 Python 循环耗时 %.2fs（> %.1fs），疑似 GIL 未被释放"
                % (pure_python_cost, CR_GIL_BLOCK_MAX_S))

            other = cr_session(reconnect=True)
            try:
                start = time.time()
                assert other.run("1+1") == 2
                other_cost = time.time() - start
            finally:
                other.close()
            assert other_cost < CR_GIL_BLOCK_MAX_S, (
                "重试窗口内另一连接请求耗时 %.2fs（> %.1fs），疑似 GIL 未被释放"
                % (other_cost, CR_GIL_BLOCK_MAX_S))

            assert retry_done.wait(CR_RECOVERY_WINDOW_MS / 1000 + CR_WINDOW_SLACK_MS / 1000 + 10), \
                "重试线程未在有界窗口内结束"
            assert "exc" in retry_error, "重试线程应因窗口耗尽抛出异常"
        finally:
            conn.close()

    def test_runBlock_retry_does_not_block_python_threads(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_block_cnt = 0")
            cr_recovery_log.clear()

            retry_done = threading.Event()
            retry_error = {}

            def retry_job():
                try:
                    script = (
                        "cr_block_cnt = cr_block_cnt + 1; "
                        "if(cr_block_cnt <= 2) makeExceptionResponse(\"ChunkResolutionException\", \"apy2078\"); "
                        "table(take(1, 20000) as a)"
                    )
                    reader = conn.run(script, fetchSize=10000)
                    total = 0
                    while reader.has_next:
                        total += len(reader.read())
                    retry_error["rows"] = total
                except Exception as e:
                    retry_error["exc"] = e
                finally:
                    retry_done.set()

            t = threading.Thread(target=retry_job, name="cr-runblock-job")
            t.start()
            assert _wait_until(lambda: len(cr_recovery_log.started()) > 0,
                               CR_GIL_RETRY_START_WAIT_S), \
                "runBlock 路径未进入 recovery 窗口: %r" % (cr_recovery_log.snapshot()[:3],)

            start = time.time()
            acc = 0
            for i in range(200000):
                acc += i
            pure_python_cost = time.time() - start
            assert pure_python_cost < CR_GIL_BLOCK_MAX_S, (
                "runBlock 重试窗口内纯 Python 循环耗时 %.2fs（> %.1fs），疑似 GIL 未释放"
                % (pure_python_cost, CR_GIL_BLOCK_MAX_S))

            assert retry_done.wait(CR_RECOVERY_WINDOW_MS / 1000 + CR_WINDOW_SLACK_MS / 1000 + 10)
            assert "exc" not in retry_error, "runBlock 重试应在窗口内成功: %r" % (retry_error,)
            assert retry_error.get("rows") == 20000, "runBlock 读取行数不符: %r" % (retry_error,)
            assert cr_recovery_log.succeeded(), "runBlock 路径应记录 recovery succeeded"
        finally:
            conn.close()

    def test_close_interrupts_retry(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_close_cnt = 0")
            cr_recovery_log.clear()

            retry_done = threading.Event()
            retry_error = {}

            def retry_job():
                try:
                    conn.run(cr_always_fail_script("cr_close_cnt"))
                except Exception as e:
                    retry_error["exc"] = e
                finally:
                    retry_done.set()

            t = threading.Thread(target=retry_job, name="cr-close-job")
            t.start()
            assert _wait_until(lambda: len(cr_recovery_log.started()) > 0,
                               CR_GIL_RETRY_START_WAIT_S), \
                "重试线程未进入 recovery 窗口: %r" % (cr_recovery_log.snapshot()[:3],)

            time.sleep(CR_CLOSE_TRIGGER_DELAY_S)
            close_start = time.time()
            conn.close()

            assert retry_done.wait(CR_CLOSE_INTERRUPT_MAX_S), (
                "close 后重试线程 %.0fs 内未退出，疑似 closed_ 检查未生效"
                % CR_CLOSE_INTERRUPT_MAX_S)
            interrupt_cost = time.time() - close_start

            exc = retry_error.get("exc")
            assert exc is not None, "close 后重试线程应抛出异常"
            msg = str(exc)
            assert ("ChunkResolutionException" in msg
                    or "Connection closed during request execution" in msg), (
                "close 后应抛原始 ChunkResolution 或连接关闭异常，实际: %r" % msg)
            assert interrupt_cost < CR_CLOSE_INTERRUPT_MAX_S, (
                "close 打断耗时 %.2fs 过长（应远小于 40s 窗口）" % interrupt_cost)

            started_logs = cr_recovery_log.started()
            assert len(started_logs) == 1, "close 打断重试时应仅记录一次 started，实际: %d" % len(started_logs)
            assert not cr_recovery_log.succeeded(), "close 打断重试失败时不应出现 succeeded 日志"

            stopped = cr_recovery_log.stopped()
            assert stopped, "close 打断应记录 recovery stopped"
            assert any("connection closed" in l for l in stopped), (
                "stopped 日志 reason 应为 connection closed，实际: %r" % (stopped[:2],))
            elapsed = cr_recovery_log.elapsed_ms()
            assert elapsed and max(elapsed) < CR_RECOVERY_WINDOW_MS, (
                "close 打断后 elapsed=%rms 应远小于 40s 窗口" % (elapsed,))
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def test_session_usable_after_window_exhausted(self):
        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_after_cnt = 0")
            with pytest.raises(RuntimeError):
                conn.run(cr_always_fail_script("cr_after_cnt"))
            assert conn.run("1+1") == 2, "窗口耗尽抛异常后会话应仍可执行普通请求"
            assert conn.isClosed() is False
        finally:
            conn.close()

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_ha_retry_keeps_same_connection(self, cr_recovery_log):
        conn = cr_ha_session()
        try:
            conn.run("cr_ha_cnt = 0")
            sid_before = conn.getSessionId()
            host_before, port_before = conn.host, conn.port
            cr_recovery_log.clear()
            result = conn.run(cr_counter_script("cr_ha_cnt", 2))
            assert result == 3, "HA 路径重试后应返回 3，实际 %r" % (result,)
            assert conn.getSessionId() == sid_before, "HA 重试应复用同一会话"
            assert (conn.host, conn.port) == (host_before, port_before), (
                "重试不应切换节点（inside existing HA requests）")
            assert cr_recovery_log.started() and cr_recovery_log.succeeded()
        finally:
            conn.close()

    @pytest.mark.CLUSTER
    @pytest.mark.xdist_group(name='cluster_test')
    def test_ha_retry_bounded(self):
        conn = cr_ha_session()
        try:
            conn.run("cr_ha_always = 0")
            start = time.time()
            with pytest.raises(RuntimeError, match="ChunkResolutionException"):
                conn.run(cr_always_fail_script("cr_ha_always"))
            cost_ms = (time.time() - start) * 1000
            assert CR_RECOVERY_WINDOW_MS * 0.8 <= cost_ms <= CR_RECOVERY_WINDOW_MS + CR_WINDOW_SLACK_MS
            assert int(conn.run("cr_ha_always")) > 10
        finally:
            conn.close()
    @pytest.mark.xdist_group(name='cr_write_db_group')
    def test_write_fails_before_append_not_written(self, cr_recovery_log):
        admin = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            self._cr_prepare_write(admin)
        finally:
            admin.close()

        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_write_cnt = 0")
            cr_recovery_log.clear()
            write_script = (
                               "cr_write_cnt = cr_write_cnt + 1; "
                               'if(cr_write_cnt <= 2) makeExceptionResponse("ChunkResolutionException", "apy2078"); '
                               'loadTable("%s", `%s).append!(table(1..1000 as id, 1..1000 as v)); '
                               "exec count(*) from loadTable(\"%s\", `%s)"
                           ) % (CR_WRITE_DB, CR_WRITE_TBL, CR_WRITE_DB, CR_WRITE_TBL)
            rows = int(conn.run(write_script))
            assert rows == 1000, "第 3 次请求应写入 1000 行，实际 %d" % rows
            assert self._cr_count_write(conn) == 1000, (
                    "失败请求未执行 append!，表中应只有 1000 行，实际 %d" % self._cr_count_write(conn))
            assert cr_recovery_log.started() and cr_recovery_log.succeeded()
        finally:
            conn.close()
            admin = ddb.Session(HOST, PORT, USER, PASSWD)
            try:
                admin.run('if(existsDatabase("%s")){dropDatabase("%s")}' % (CR_WRITE_DB, CR_WRITE_DB))
            finally:
                admin.close()
    @pytest.mark.xdist_group(name='cr_write_db_group')
    def test_write_replay_after_append_behavior(self, cr_recovery_log):
        admin = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            self._cr_prepare_write(admin)
        finally:
            admin.close()

        conn = cr_session(reconnect=True)
        try:
            conn.run("cr_replay_cnt = 0")
            cr_recovery_log.clear()
            write_script = (
                "cr_replay_cnt = cr_replay_cnt + 1; "
                'loadTable("%s", `%s).append!(table(1..1000 as id, 1..1000 as v)); '
                'if(cr_replay_cnt <= 2) makeExceptionResponse("ChunkResolutionException", "apy2078"); '
                "exec count(*) from loadTable(\"%s\", `%s)"
            ) % (CR_WRITE_DB, CR_WRITE_TBL, CR_WRITE_DB, CR_WRITE_TBL)
            rows = int(conn.run(write_script))
            table_rows = self._cr_count_write(conn)

            assert cr_recovery_log.started() and cr_recovery_log.succeeded(), (
                "写后抛异常应触发重试并最终成功，日志: %r"
                % (cr_recovery_log.snapshot()[:3],))
            assert rows >= 1000, (
                "重试后应至少返回本次写入的 1000 行，实际 %d" % rows)

            assert table_rows == 1000, (
                "写后重放应因负 seqNo 幂等而不重复（预期表行数 1000），实际 %d。"
                "若为 3000，说明负 seqNo 未阻止重复写入，幂等行为已变化；"
                "若为 2000 等中间值，说明部分重放写入，需排查" % table_rows)
        finally:
            conn.close()
            admin = ddb.Session(HOST, PORT, USER, PASSWD)
            try:
                admin.run('if(existsDatabase("%s")){dropDatabase("%s")}' % (CR_WRITE_DB, CR_WRITE_DB))
            finally:
                admin.close()
    def test_s04009_exemption_on_run_script(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("""
                def s04009Func(){
                    makeExceptionResponse("ChunkResolutionException", "RefId: S04009 test")
                }
            """)
            cr_recovery_log.clear()
            start = time.time()
            with pytest.raises(Exception, match="ChunkResolutionException"):
                conn.run("s04009Func()")

            cost = time.time() - start
            assert cost < 1.0, "run(script) 路径 S04009 应豁免重试，实际耗时 %.2fs" % cost
            assert not cr_recovery_log.started(), "S04009 不应触发 recovery"
        finally:
            conn.close()

    def test_s04009_exemption_on_run_func_args(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("""
                def s04009FuncArgs(x){
                    makeExceptionResponse("ChunkResolutionException", "RefId: S04009 test")
                    return x
                }
            """)
            cr_recovery_log.clear()
            start = time.time()
            with pytest.raises(Exception):
                conn.run("s04009FuncArgs", 1)
            cost = time.time() - start

            assert cost < 1.0, "run(func, *args) 路径未豁免 S04009，耗时 %.2fs" % cost
            assert not cr_recovery_log.started(), "S04009 不应触发 recovery"
        finally:
            conn.close()

    def test_s04009_exemption_on_call_func(self, cr_recovery_log):
        conn = cr_session(reconnect=True)
        try:
            conn.run("""
                def s04009Func(){
                    makeExceptionResponse("ChunkResolutionException", "RefId: S04009 test")
                }
            """)
            cr_recovery_log.clear()
            start = time.time()
            with pytest.raises(Exception):
                conn.call("s04009Func")

            cost = time.time() - start
            assert cost < 1.0, (
                    "call 路径漏了 S04009 豁免，进入了重试逻辑（耗时 %.2fs）。"
                    "预期应在 1s 内直接抛出" % cost
            )
            assert not cr_recovery_log.started(), "【BUG】call 路径不应触发 recovery"
        finally:
            conn.close()