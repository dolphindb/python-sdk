from dolphindb import SubscribeInfo, ThreadedClient, ThreadedStreamingClientConfig, SubscribeState
import time
import pytest
import dolphindb as ddb
from setup.settings import HOST, PORT, USER, PASSWD
import threading

TABLE_PREFIX = "api2090_tbl_"
ACTION_PREFIX = "api2090_act_"

WAIT_SECONDS = 20

def state_name(state) -> str:
    return getattr(state, "name", str(state))


def topic_key(host, port, table, action) -> str:
    return "%s/%s/%s/%s" % (host, port, table, action)


def stop_publish(admin_conn, table, action):
    df = admin_conn.run(
        'select * from getStreamingStat("pubTables") where tableName=`%s and actions=`%s' % (table, action)
    )
    for _, row in df.iterrows():
        ip, port = str(row["subscriber"]).split(":")
        admin_conn.run('stopPublishTable("%s", %s, "%s", "%s")' % (ip, port, table, row["actions"]))
    return len(df)


def drop_table(admin_conn, table):
    admin_conn.run("try{undef(`%s, SHARED)}catch(ex){}" % table)


def wait_for_state(sub_conn, table, action, expected, timeout=WAIT_SECONDS, admin_conn=None,
                   drop_when_disconnected=False):
    deadline = time.time() + timeout
    last = None
    dropped = False
    while time.time() < deadline:
        status = sub_conn.getSubscriptionStatus(HOST, PORT, table, action)
        last = status
        name = state_name(status.state)
        if drop_when_disconnected and not dropped and name in ("Disconnected", "Resubscribing"):
            if admin_conn is not None:
                drop_table(admin_conn, table)
                dropped = True
        if name in expected:
            return status
        time.sleep(0.2)
    raise AssertionError(
        "等待订阅状态进入 %r 超时（%.0fs），最后状态=%s last_error=%r attempts=%s"
        % (expected, timeout, state_name(last.state), last.last_error, last.reconnect_attempts)
    )


class SubscriptionFixture:
    def __init__(self, tag, callback=None):
        self.table = TABLE_PREFIX + tag
        self.action = ACTION_PREFIX + tag
        self.admin = ddb.Session(HOST, PORT, USER, PASSWD)
        self.subscriber = ddb.Session(HOST, PORT, USER, PASSWD)
        self.subscriber.enableStreaming(callback=callback)
        self.received = []

    def create_table(self):
        self.admin.run("""
            if(`{t} in objs(true)['name']) undef(`{t}, SHARED)
            share streamTable(100:0, [`a,`b], [INT, STRING]) as `{t}
        """.format(t=self.table))
        return self.table

    def subscribe(self, action=None, handler=None, **kwargs):
        action = action or self.action
        handler = handler or (lambda msg: self.received.append(msg))
        if "resub" not in kwargs:
            kwargs["resub"] = True
        if "resubscribeInterval" not in kwargs:
            kwargs["resubscribeInterval"] = 1000

        self.subscriber.subscribe(
            HOST, PORT, handler, self.table, action,
            userName=USER, password=PASSWD, **kwargs
        )
        return action

    def cleanup(self):
        try:
            for key in list(self.subscriber.getSubscriptionStatuses().keys()):
                parts = key.split("/")
                try:
                    self.subscriber.unsubscribe(HOST, PORT, parts[2], parts[3])
                except Exception:
                    pass
        except Exception:
            pass
        try:
            stop_publish(self.admin, self.table, self.action)
        except Exception:
            pass
        try:
            drop_table(self.admin, self.table)
        except Exception:
            pass
        for conn in (self.subscriber, self.admin):
            try:
                conn.close()
            except Exception:
                pass


@pytest.fixture
def make_sub(request):
    fixtures = []

    def _make(tag=None, callback=None):
        base = tag or request.node.name
        safe = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in base)[:28]
        fx = SubscriptionFixture(safe, callback=callback)
        fx.create_table()
        fixtures.append(fx)
        return fx

    yield _make

    for fx in fixtures:
        fx.cleanup()


class TestSubscriptionStatus:
    def test_status_connected_after_subscribe(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        assert state_name(status.state) == "Connected"
        assert not status.last_error, "Connected 状态下 last_error 应为空，实际 %r" % (status.last_error,)
        assert status.reconnect_attempts == 0

        all_statuses = fx.subscriber.getSubscriptionStatuses()
        key = topic_key(HOST, PORT, fx.table, fx.action)
        assert key in all_statuses, "getSubscriptionStatuses 应包含 %s，实际 %r" % (key, list(all_statuses))
        assert state_name(all_statuses[key].state) == "Connected"
        assert all_statuses[key].info.table_name == fx.table
        assert all_statuses[key].info.action_name == fx.action

        fx.admin.run('insert into {t} values(1, "a")'.format(t=fx.table))
        deadline = time.time() + 10
        while time.time() < deadline and not fx.received:
            time.sleep(0.2)
        assert fx.received, "订阅后未收到数据，状态 Connected 与实际数据流不符"

    def test_status_detects_upstream_cancel(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        cancelled = stop_publish(fx.admin, fx.table, fx.action)
        assert cancelled >= 1, "未在 pubTables 中找到该订阅，无法模拟上游取消"

        status = wait_for_state(
            fx.subscriber, fx.table, fx.action, {"ResubscribeFailed"},
            admin_conn=fx.admin, drop_when_disconnected=True,
        )

        assert state_name(status.state) == "ResubscribeFailed"
        assert status.last_error, "上游取消后 last_error 不应为空"
        assert ("doesn't have the table" in status.last_error
                or "not have the table" in status.last_error), (
            "last_error 应包含上游表不存在的信息，实际 %r" % (status.last_error,)
        )
        assert status.reconnect_attempts >= 1, (
            "应记录重订阅失败次数，实际 %s" % (status.reconnect_attempts,)
        )

    def test_status_recovers_after_table_recreated(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        stop_publish(fx.admin, fx.table, fx.action)
        wait_for_state(
            fx.subscriber, fx.table, fx.action, {"ResubscribeFailed"},
            admin_conn=fx.admin, drop_when_disconnected=True,
        )

        fx.admin.run("""
            if(`{t} in objs(true)['name']) undef(`{t}, SHARED)
            share streamTable(100:0, [`a,`b], [INT, STRING]) as `{t}
        """.format(t=fx.table))

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert not status.last_error, "恢复为 Connected 后 last_error 应清空，实际 %r" % (status.last_error,)
        assert status.reconnect_attempts == 0, (
            "恢复后重订阅计数应归零，实际 %s" % (status.reconnect_attempts,)
        )


    def test_state_callback_receives_transitions(self, make_sub):
        events = []

        def callback(state, info, err):
            events.append((state_name(state), err))
            return True

        fx = make_sub(callback=callback)
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        stop_publish(fx.admin, fx.table, fx.action)
        wait_for_state(
            fx.subscriber, fx.table, fx.action, {"ResubscribeFailed"},
            admin_conn=fx.admin, drop_when_disconnected=True,
        )

        names = [n for n, _ in events]
        assert "Connected" in names, "回调未收到 Connected，实际 %r" % (names,)
        assert "Disconnected" in names, "回调未收到 Disconnected，实际 %r" % (names,)
        assert "ResubscribeFailed" in names, "回调未收到 ResubscribeFailed，实际 %r" % (names,)

        failed = [err for n, err in events if n == "ResubscribeFailed"]
        assert failed and failed[0], "ResubscribeFailed 回调应带错误信息，实际 %r" % (failed,)

    def test_statuses_dict_lists_all_and_removes_after_unsubscribe(self, make_sub):
        fx = make_sub()
        fx.subscribe(action="act_a")
        fx.subscribe(action="act_b")
        wait_for_state(fx.subscriber, fx.table, "act_a", {"Connected"})
        wait_for_state(fx.subscriber, fx.table, "act_b", {"Connected"})

        keys = set(fx.subscriber.getSubscriptionStatuses().keys())
        assert topic_key(HOST, PORT, fx.table, "act_a") in keys
        assert topic_key(HOST, PORT, fx.table, "act_b") in keys

        fx.subscriber.unsubscribe(HOST, PORT, fx.table, "act_a")
        time.sleep(0.5)
        keys_after = set(fx.subscriber.getSubscriptionStatuses().keys())
        assert topic_key(HOST, PORT, fx.table, "act_a") not in keys_after, "退订后状态应被移除"
        assert topic_key(HOST, PORT, fx.table, "act_b") in keys_after, "退订一个订阅不应影响其它订阅"

        with pytest.raises(RuntimeError, match="not exists"):
            fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, "act_a")

    def test_status_isolated_between_subscriptions(self, make_sub):
        fx = make_sub()
        fx.subscribe(action="act_keep")
        fx.subscribe(action="act_cancel")
        wait_for_state(fx.subscriber, fx.table, "act_keep", {"Connected"})
        wait_for_state(fx.subscriber, fx.table, "act_cancel", {"Connected"})

        stop_publish(fx.admin, fx.table, "act_cancel")

        deadline = time.time() + WAIT_SECONDS
        observed_change = False
        while time.time() < deadline:
            statuses = fx.subscriber.getSubscriptionStatuses()
            cancel_state = state_name(statuses[topic_key(HOST, PORT, fx.table, "act_cancel")].state)
            keep_state = state_name(statuses[topic_key(HOST, PORT, fx.table, "act_keep")].state)
            assert keep_state == "Connected", (
                "act_keep 不应受 act_cancel 影响，实际 %s" % keep_state
            )
            if cancel_state != "Connected":
                observed_change = True
                break
            time.sleep(0.2)
        assert observed_change, "取消 act_cancel 后未观测到其状态变化"

    def test_status_query_error_cases(self, make_sub):
        no_stream = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            with pytest.raises(RuntimeError, match="streaming is not enabled"):
                no_stream.getSubscriptionStatus(HOST, PORT, "any_table", "any_action")
            with pytest.raises(RuntimeError, match="streaming is not enabled"):
                no_stream.getSubscriptionStatuses()
        finally:
            no_stream.close()

        fx = make_sub()
        with pytest.raises(RuntimeError, match="not exists"):
            fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, "never_subscribed")
        assert fx.subscriber.getSubscriptionStatuses() == {}

    def test_upstream_cancel_without_drop(self, make_sub):
        fx = make_sub()

        fx.subscribe(resub=False)
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        cancelled = stop_publish(fx.admin, fx.table, fx.action)
        assert cancelled >= 1, "未能在 pubTables 中找到该订阅"

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Disconnected"})

        assert state_name(status.state) == "Disconnected"
        assert status.last_error, "Disconnected 状态下 last_error 不应为空"
        assert "Read stream socket failed" in status.last_error or "connection closed" in status.last_error, \
            "last_error 应包含 socket 断开的信息，实际 %r" % (status.last_error,)
        assert status.reconnect_attempts == 0, "resub=False 时，不应该有重连尝试次数"

        time.sleep(2)
        final_status = fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, fx.action)
        assert state_name(final_status.state) == "Disconnected", "resub=False 时状态应稳定在 Disconnected"

    def test_callback_aborts_resubscribe_on_disconnect(self, make_sub):
        callback_events = []

        def cb(state, info, err):
            state_str = state_name(state)
            callback_events.append(state_str)
            if state_str == "Disconnected":
                return False
            return True

        fx = make_sub(callback=cb)
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        cancelled = stop_publish(fx.admin, fx.table, fx.action)
        assert cancelled >= 1

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Disconnected"})

        assert state_name(status.state) == "Disconnected"
        assert status.last_error, "Disconnected 状态下 last_error 不应为空"
        assert "Read stream socket failed" in status.last_error or "connection closed" in status.last_error, \
            "last_error 应包含 socket 断开的信息，实际 %r" % (status.last_error,)

        time.sleep(2)
        current_status = fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, fx.action)
        assert state_name(current_status.state) == "Disconnected", "回调返回 False 后，不应再发生重订阅"

        assert "Connected" in callback_events
        assert "Disconnected" in callback_events
        assert "Resubscribing" not in callback_events, "被拦截后不应出现 Resubscribing 状态"

    def test_get_status_via_subscribe_info_object(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        info = SubscribeInfo(host=HOST, port=PORT, table_name=fx.table, action_name=fx.action)
        status = fx.subscriber.getSubscriptionStatus(info)

        assert state_name(status.state) == "Connected"
        assert status.info.table_name == fx.table

    def test_status_callback_exception_does_not_crash(self, make_sub):
        def bad_callback(state, info, err):
            raise ValueError("Deliberate callback crash for testing")

        fx = make_sub(callback=bad_callback)
        fx.subscribe()

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert state_name(status.state) == "Connected"

    def test_unsubscribe_idempotent_and_cleanup(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        fx.subscriber.unsubscribe(HOST, PORT, fx.table, fx.action)

        assert fx.subscriber.getSubscriptionStatuses() == {}

        with pytest.raises(RuntimeError, match="not exists"):
            fx.subscriber.unsubscribe(HOST, PORT, fx.table, fx.action)

    def test_batch_subscribe_returns_correct_statuses(self, make_sub):
        fx = make_sub()
        fx.subscribe(action="act_batch_1")
        fx.subscribe(action="act_batch_2")

        wait_for_state(fx.subscriber, fx.table, "act_batch_1", {"Connected"})
        wait_for_state(fx.subscriber, fx.table, "act_batch_2", {"Connected"})

        all_statuses = fx.subscriber.getSubscriptionStatuses()

        key1 = topic_key(HOST, PORT, fx.table, "act_batch_1")
        key2 = topic_key(HOST, PORT, fx.table, "act_batch_2")

        assert key1 in all_statuses
        assert key2 in all_statuses
        assert state_name(all_statuses[key1].state) == "Connected"
        assert state_name(all_statuses[key2].state) == "Connected"

        fx.subscriber.unsubscribe(HOST, PORT, fx.table, "act_batch_1")
        time.sleep(0.5)

        after_statuses = fx.subscriber.getSubscriptionStatuses()
        assert key1 not in after_statuses
        assert key2 in after_statuses
        assert state_name(after_statuses[key2].state) == "Connected"

    def test_status_reconnect_with_backup_sites(self, make_sub):
        fx = make_sub()

        backup_sites = ["%s:%s" % (HOST, PORT)]

        fx.subscriber.subscribe(
            HOST, PORT, lambda msg: None, fx.table, fx.action,
            resub=True, resubscribeInterval=1000,
            backupSites=backup_sites,
            userName=USER, password=PASSWD
        )

        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        stop_publish(fx.admin, fx.table, fx.action)

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        assert status.info.host == HOST
        assert status.info.port == PORT
        assert status.reconnect_attempts == 0

    def test_pubTables_consistent_with_status(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        df = fx.admin.run(f'select * from getStreamingStat("pubTables") where tableName=`{fx.table}')

        assert len(df) >= 1, "服务端 pubTables 中未找到该订阅"
        sub_ip_port = df['subscriber'][0]

        fx.subscriber.unsubscribe(HOST, PORT, fx.table, fx.action)
        assert topic_key(HOST, PORT, fx.table, fx.action) not in fx.subscriber.getSubscriptionStatuses()

        time.sleep(1)
        df_after = fx.admin.run(
            f'select * from getStreamingStat("pubTables") where tableName=`{fx.table} and subscriber="{sub_ip_port}"')
        assert len(df_after) == 0, "退订后服务端 pubTables 仍有残留"

    def test_callback_return_none_keeps_default_behavior(self, make_sub):
        def cb(state, info, err):
            return None

        fx = make_sub(callback=cb)
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        stop_publish(fx.admin, fx.table, fx.action)

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert status.reconnect_attempts == 0

    def test_concurrent_subscribe_unsubscribe(self, make_sub):
        fx = make_sub()
        stop_event = threading.Event()
        errors = []

        def worker():
            while not stop_event.is_set():
                try:
                    fx.subscriber.subscribe(
                        HOST, PORT, lambda msg: None, fx.table, "act_race",
                        resub=False, userName=USER, password=PASSWD
                    )
                    fx.subscriber.unsubscribe(HOST, PORT, fx.table, "act_race")
                except Exception as e:
                    if "already exists" not in str(e) and "not exists" not in str(e):
                        errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(3)]
        for t in threads: t.start()

        for _ in range(30):
            try:
                fx.subscriber.getSubscriptionStatuses()
            except Exception as e:
                errors.append(e)
            time.sleep(0.1)

        stop_event.set()
        for t in threads: t.join()

        assert not errors, "并发订阅/退订出现未知异常: %r" % (errors[:3],)

        try:
            fx.subscriber.unsubscribe(HOST, PORT, fx.table, "act_race")
        except Exception:
            pass

    def test_rapid_reconnect_handles_late_events(self, make_sub):
        fx = make_sub()
        fx.subscriber.subscribe(
            HOST, PORT, lambda msg: None, fx.table, fx.action,
            resub=True, resubscribeInterval=100, userName=USER, password=PASSWD
        )
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        for _ in range(3):
            stop_publish(fx.admin, fx.table, fx.action)
            time.sleep(0.05)

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert status.reconnect_attempts == 0
        assert not status.last_error

    def test_self_unsubscribe_inside_callback(self, make_sub):

        def cb(state, info, err):
            if state_name(state) == "Connected":
                try:
                    fx.subscriber.unsubscribe(HOST, PORT, fx.table, fx.action)
                except Exception:
                    pass
            return True

        fx = make_sub(callback=cb)
        fx.subscribe()

        deadline = time.time() + 5
        while time.time() < deadline:
            if fx.subscriber.getSubscriptionStatuses() == {}:
                break
            time.sleep(0.2)

        assert fx.subscriber.getSubscriptionStatuses() == {}, "回调内自退订未能正确清理状态字典"

    def test_subscribe_nonexistent_table_then_create(self, make_sub):
        fx = make_sub()
        drop_table(fx.admin, fx.table)

        fx.subscribe()

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"ResubscribeFailed"})
        assert "doesn't have the table" in status.last_error or "not have the table" in status.last_error

        fx.create_table()

        status_connected = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert not status_connected.last_error
        assert status_connected.reconnect_attempts == 0

    def test_multi_session_isolation(self, make_sub):
        fx = make_sub()

        sub2 = ddb.Session(HOST, PORT, USER, PASSWD)
        sub2.enableStreaming()
        action2 = "act_session2"

        try:
            fx.subscribe()
            sub2.subscribe(HOST, PORT, lambda msg: None, fx.table, action2, resub=True, userName=USER, password=PASSWD)

            wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
            wait_for_state(sub2, fx.table, action2, {"Connected"})

            stop_publish(fx.admin, fx.table, fx.action)

            wait_for_state(fx.subscriber, fx.table, fx.action, {"Disconnected", "Resubscribing", "ResubscribeFailed"})

            status2 = sub2.getSubscriptionStatus(HOST, PORT, fx.table, action2)
            assert state_name(status2.state) == "Connected", "Session2 不应受 Session1 取消订阅的影响"
        finally:
            try:
                sub2.unsubscribe(HOST, PORT, fx.table, action2)
            except Exception:
                pass
            sub2.close()

    def test_thread_pooled_client_status(self, make_sub):
        fx = make_sub()

        pool_sub = ddb.Session(HOST, PORT, USER, PASSWD)
        events = []

        def pool_cb(state, info, err):
            events.append(state_name(state))
            return True

        pool_sub.enableStreaming(threadCount=4, callback=pool_cb)

        try:
            pool_sub.subscribe(
                HOST, PORT, lambda msg: None, fx.table, "act_pool",
                resub=True, resubscribeInterval=1000, userName=USER, password=PASSWD
            )

            wait_for_state(pool_sub, fx.table, "act_pool", {"Connected"})
            assert "Connected" in events

            fx.admin.run('insert into {t} values(1, "a")'.format(t=fx.table))
            time.sleep(1)
            assert state_name(pool_sub.getSubscriptionStatus(HOST, PORT, fx.table, "act_pool").state) == "Connected"

            stop_publish(fx.admin, fx.table, "act_pool")

            wait_for_state(pool_sub, fx.table, "act_pool", {"Connected", "Disconnected", "Resubscribing"})
        finally:
            try:
                pool_sub.unsubscribe(HOST, PORT, fx.table, "act_pool")
            except Exception:
                pass
            pool_sub.close()

    def test_disconnect_with_large_backlog(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        fx.admin.run(f'''
            t = table(1..100000 as a, take("bulk", 100000) as b)
            tableInsert(`{fx.table}, t)
        ''')

        stop_publish(fx.admin, fx.table, fx.action)

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        assert status.reconnect_attempts == 0
        assert not status.last_error

    def test_exit_while_resubscribing(self, make_sub):
        fx = make_sub()
        drop_table(fx.admin, fx.table)

        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"ResubscribeFailed"})

        fx.subscriber.close()

        status = fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, fx.action)
        assert status is not None
        assert state_name(status.state) == "ResubscribeFailed"

        all_statuses = fx.subscriber.getSubscriptionStatuses()
        assert isinstance(all_statuses, dict)

        try:
            fx.subscriber.unsubscribe(HOST, PORT, fx.table, fx.action)
        except Exception:
            pass

    def test_persistent_stream_table_reconnect(self, make_sub):
        fx = make_sub()

        fx.admin.run(f'''
            if(`{fx.table} in objs(true)['name']) undef(`{fx.table}, SHARED)
            enableTableShareAndPersistence(table=streamTable(10000:0, [`a,`b], [INT, STRING]), tableName=`{fx.table}, cacheSize=10000)
        ''')

        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        fx.admin.run(f'insert into {fx.table} values(100, "persist")')
        time.sleep(1)
        assert len(fx.received) > 0, "未收到持久化流表的数据"

        stop_publish(fx.admin, fx.table, fx.action)
        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert status.reconnect_attempts == 0

    def test_disconnect_on_empty_stream(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        cancelled = stop_publish(fx.admin, fx.table, fx.action)
        assert cancelled >= 1

        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert status.reconnect_attempts == 0
        assert not status.last_error

    def test_session_not_enabled_errors_consistently(self):
        plain_session = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            with pytest.raises(RuntimeError, match="streaming is not enabled"):
                plain_session.getSubscriptionStatus(HOST, PORT, "dummy", "dummy")
            with pytest.raises(RuntimeError, match="streaming is not enabled"):
                plain_session.getSubscriptionStatuses()
        finally:
            plain_session.close()

    def test_multiple_subscriptions_cleanup_on_session_gc(self, make_sub):
        fx = make_sub()
        fx.subscribe(action="act_gc_1")
        fx.subscribe(action="act_gc_2")
        wait_for_state(fx.subscriber, fx.table, "act_gc_1", {"Connected"})
        wait_for_state(fx.subscriber, fx.table, "act_gc_2", {"Connected"})

        df = fx.admin.run(f'select * from getStreamingStat("pubTables") where tableName=`{fx.table}')
        assert len(df) >= 2

        subscriber_ref = fx.subscriber
        fx.subscriber = None

        del subscriber_ref
        import gc
        gc.collect()

        time.sleep(2)
        df_after = fx.admin.run(f'select * from getStreamingStat("pubTables") where tableName=`{fx.table}')
        assert len(df_after) == 0, "Session GC 后服务端仍残留发布记录"

    def test_reverse_mode_connection_isolation(self, make_sub):
        fx = make_sub()

        action_a = "act_close_a"
        action_b = "act_health_b"
        fx.subscribe(action=action_a)
        fx.subscribe(action=action_b)

        wait_for_state(fx.subscriber, fx.table, action_a, {"Connected"})
        wait_for_state(fx.subscriber, fx.table, action_b, {"Connected"})

        status_b_before = fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, action_b)
        assert status_b_before.reconnect_attempts == 0

        try:
            fx.admin.run(f'try{{activeClosePublishConnection("{action_a}", "{fx.table}")}}catch(ex){{}}')
        except Exception:
            stop_publish(fx.admin, fx.table, action_a)

        time.sleep(5)

        status_b_after = fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, action_b)

        assert state_name(status_b_after.state) == "Connected", "健康订阅 B 不应断连"

        assert status_b_after.reconnect_attempts == 0, "健康订阅 B 不应发生重连尝试"

        assert not status_b_after.last_error, "健康订阅 B 不应产生错误日志"

        status_a_after = wait_for_state(fx.subscriber, fx.table, action_a, {"Connected"})
        assert state_name(status_a_after.state) == "Connected"

    def test_unsubscribe_after_reconnect_closes_new_connection(self, make_sub):
        fx = make_sub()
        fx.subscribe()
        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        df_before = fx.admin.run(
            f'select * from getStreamingStat("pubTables") where tableName=`{fx.table} and actions=`{fx.action}')
        assert len(df_before) >= 1
        old_subscriber = df_before['subscriber'][0]

        stop_publish(fx.admin, fx.table, fx.action)

        wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})

        deadline = time.time() + 5
        new_subscriber = None
        while time.time() < deadline:
            df_after = fx.admin.run(
                f'select * from getStreamingStat("pubTables") where tableName=`{fx.table} and actions=`{fx.action}')
            if len(df_after) >= 1:
                new_subscriber = df_after['subscriber'][0]
                break
            time.sleep(0.2)

        assert new_subscriber is not None, "重连后未能查到服务端发布记录"
        assert old_subscriber != new_subscriber, "重连后客户端源端口应发生变化（新连接）"

        fx.subscriber.unsubscribe(HOST, PORT, fx.table, fx.action)

        time.sleep(1)
        deadline = time.time() + 5
        while time.time() < deadline:
            df_final = fx.admin.run(
                f'select * from getStreamingStat("pubTables") where tableName=`{fx.table} and actions=`{fx.action}')
            if len(df_final) == 0:
                break
            time.sleep(0.2)

        assert len(df_final) == 0, (
            f"退订后服务端仍残留发布连接。原连接: {old_subscriber}, 新连接: {new_subscriber}。"
            "存在新连接未正确关闭的泄漏问题（refreshConnectionMeta 未生效）。"
        )

    def test_get_subscription_status_invalid_args(self, make_sub):
        fx = make_sub()

        with pytest.raises(TypeError):
            fx.subscriber.getSubscriptionStatus()

        with pytest.raises(TypeError):
            fx.subscriber.getSubscriptionStatus(HOST)

        with pytest.raises(TypeError):
            fx.subscriber.getSubscriptionStatus(HOST, PORT)

        with pytest.raises(ValueError):
            fx.subscriber.getSubscriptionStatus(1, PORT, fx.table)

        with pytest.raises(ValueError):
            fx.subscriber.getSubscriptionStatus(HOST, "str", fx.table)

        with pytest.raises(ValueError):
            fx.subscriber.getSubscriptionStatus(HOST, PORT, 1)

        with pytest.raises(TypeError):
            fx.subscriber.getSubscriptionStatus(HOST, PORT, fx.table, fx.action, "extra_arg")

    def test_get_status_via_subscribe_info_missing_fields(self):
        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo()

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(HOST)

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(host=HOST, port=PORT)

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(host=1, port=PORT, table_name="t")

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(host=HOST, port="invalid_port", table_name="t")

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(host=HOST, port=PORT, table_name=1)

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(host=HOST, port=PORT, table_name="t", action_name=1)

        with pytest.raises((TypeError, ValueError)):
            SubscribeInfo(host=HOST, port=PORT, invalid_field = "test")


    def test_enable_streaming_invalid_callback(self):
        session = ddb.Session(HOST, PORT, USER, PASSWD)
        try:
            with pytest.raises((ValueError, TypeError)):
                session.enableStreaming(callback="not_a_callback")
        finally:
            session.close()

    def test_callback_invalid_return_type(self, make_sub):
        def bad_return_cb(state, info, err):
            return "invalid_return"

        fx = make_sub(callback=bad_return_cb)

        fx.subscribe()
        status = wait_for_state(fx.subscriber, fx.table, fx.action, {"Connected"})
        assert state_name(status.state) == "Connected"
