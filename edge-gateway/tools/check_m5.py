#!/usr/bin/env python3
"""Bounded-memory independent recheck of M5 long-run evidence."""
import argparse
import csv
import gzip
import hashlib
import json
import math
import sqlite3
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def rows(path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def stamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def pct95(values):
    ordered = sorted(values)
    require(ordered, "缺少性能样本")
    return ordered[math.ceil(len(ordered) * .95) - 1]


def tail_artifacts(directory):
    """Verify an appended recovery case without rewriting the original capture."""
    from itertools import zip_longest
    directory=Path(directory).resolve()
    base=directory/'snapshot.db'
    index=directory/'tail-replay-index.json'
    if not index.exists():return base,[],{'tail_replay':None}
    child=(directory/json.loads(index.read_text(encoding='utf-8'))['directory']).resolve()
    require(child.parent==directory and child.name.startswith('post-stop-replay-'),'尾部证据路径越界')
    evidence=json.loads((child/'tail-replay.json').read_text(encoding='utf-8'))
    require(evidence['status']=='PASS','尾部回放尚未通过')
    after=child/'after-replay.db'
    with sqlite3.connect(base.as_uri()+'?mode=ro',uri=True) as old, \
            sqlite3.connect(after.as_uri()+'?mode=ro',uri=True) as new:
        for db in (old,new):
            require(db.execute('PRAGMA integrity_check').fetchall()==[('ok',)],'尾部数据库完整性失败')
            require(db.execute('PRAGMA foreign_key_check').fetchall()==[],'尾部数据库外键失败')
        for table,order in (('metadata','key'),('alarm_metadata','key'),('alarm_events','id')):
            require(list(old.execute(f'SELECT * FROM {table} ORDER BY {order}'))==
                    list(new.execute(f'SELECT * FROM {table} ORDER BY {order}')),
                    '尾部重启改变了身份/告警：'+table)
        query='SELECT l.id,l.message_id,l.hash,l.acked,h.payload,h.created_at FROM ledger l JOIN history h ON h.id=l.id ORDER BY l.id'
        pending={}; count=0
        for previous,current in zip_longest(old.execute(query),new.execute(query)):
            require(previous is not None and current is not None,'尾部重启改变了消息集合')
            require(previous[:3]==current[:3] and previous[4:]==current[4:],'尾部重启改变了稳定ID/hash/原始历史')
            require(current[3]==1,'尾部重启后仍有未确认记录')
            count+=1
            if not previous[3]:pending[previous[1]]={'id':previous[0],'hash':previous[2],'payload':previous[4]}
        require(new.execute('SELECT count(*) FROM ledger').fetchone()[0]==count and
                new.execute('SELECT count(*) FROM history').fetchone()[0]==count and
                new.execute('SELECT count(*) FROM outbox').fetchone()[0]==0,'尾部重启集合或待发状态不完整')
    declared={row['message_id']:row for row in evidence['before']['pending']}
    require(pending and declared.keys()==pending.keys(),'尾部回放前集合不匹配')
    for mid,row in pending.items():
        require(all(declared[mid][key]==value for key,value in row.items()),'尾部回放前原文/hash不匹配')
    config=json.loads((directory/'config.json').read_text(encoding='utf-8'))
    config['schema_version']=3;config.pop('alarm',None)
    require(config==json.loads((child/'config-replay.json').read_text(encoding='utf-8')),
            '尾部测试配置超出纯传输版本转换')
    for key in ('driver_stop','subscriber_stop','broker_stop'):
        if key!='driver_stop' and key not in evidence:continue
        stopped=evidence[key]
        require(stopped['exit_code']==0 and 0<=stopped['stop_seconds']<=5,'尾部进程未正常有界停止：'+key)
    received=list(rows(child/'received.jsonl')); found=set(); delays=[]
    for record in received:
        raw=record['payload']; body=json.loads(raw);mid=body['message_id']
        require(mid in pending,'尾部回放夹入非待发消息')
        require(raw==pending[mid]['payload'] and hashlib.sha256(raw.encode()).hexdigest()==pending[mid]['hash'],
                '尾部回放原文字节不符')
        found.add(mid);delays.append(record['received_monotonic']-evidence['started_monotonic'])
    require(found==pending.keys() and delays and 0<=min(delays)<=5 and max(delays)<=30,
            '尾部回放集合或5秒/30秒接收门槛失败')
    ack_seconds=evidence['replay'].get('all_acked_seconds')
    if ack_seconds is not None:require(0<=ack_seconds<=30,'尾部本地确认超过30秒')
    else:require(evidence['replay'].get('within_all_30s') is True,'缺少独立尾部有界确认检查记录')
    scope=evidence.get('received_log_scope','separate_capture')
    require(scope in ('separate_capture','subset_of_main'),'尾部接收日志关联范围无效')
    return after,([child/'received.jsonl'] if scope=='separate_capture' else []),{
        'tail_replay':child.name,'tail_pending_before':len(pending),'tail_pending_after':0,
        'tail_received_first_seconds':min(delays),'tail_received_all_seconds':max(delays),
        'tail_local_ack_seconds':ack_seconds,'tail_local_ack_evidence':
            'exact observed duration' if ack_seconds is not None else 'independent bounded replay; exact duration not recorded'}


def check_resources(directory):
    available=[]; inside=[]; unavailable=[]; closing=0; observed_rss=[]
    for row in rows(Path(directory)/'resources.jsonl'):
        elapsed=float(row['elapsed'])
        require(elapsed>=0,'资源记录出现负时间')
        if row.get('available') is True:
            require(isinstance(row.get('rss_kib'),int) and row['rss_kib']>=0,'RSS观测无效')
            observed_rss.append(row['rss_kib'])
        if elapsed>=1800:
            closing+=1
            continue
        if inside:require(0<elapsed-float(inside[-1]['elapsed'])<=1.5,'逐秒资源记录缺样或时间倒序')
        inside.append(row)
        if row.get('available') is not True:
            require(900<=elapsed<940 and bool(row.get('reason')),'运行区间出现非正常重启的资源不可用')
            unavailable.append(row)
            continue
        require(isinstance(row.get('pid'),int) and row['pid']>0,'资源记录缺少真实PID')
        for field in ('rss_kib','threads','fds','cpu_ticks','clock_ticks'):
            require(isinstance(row.get(field),int) and row[field]>=0,'资源字段无效：'+field)
        require(row['clock_ticks']>0,'CPU计时频率无效')
        available.append(row)
    require(inside and float(inside[0]['elapsed'])<=1 and float(inside[-1]['elapsed'])>=1799,
        '资源观测未完整覆盖预定1800秒')
    require(len(inside)>=1799,'逐秒资源记录数量不足')
    require(observed_rss and max(observed_rss)<=512*1024,'RSS峰值超过512MiB')
    baseline=[r for r in available if 120<=float(r['elapsed'])<=300]
    ending=[r for r in available if 1500<=float(r['elapsed'])<1800]
    require(baseline and ending,'资源基线或末段记录缺失')
    growth=statistics.median(r['rss_kib'] for r in ending)-statistics.median(r['rss_kib'] for r in baseline)
    require(growth<=64*1024,'RSS中位数增长超过64MiB')
    increases={}
    for field in ('threads','fds'):
        increases[field]=max(r[field] for r in ending)-max(r[field] for r in baseline)
        require(increases[field]<=4,field+'末段最大值增长超过4')
    per_pid={}
    for row in available:
        pid=row['pid']
        if pid not in per_pid:
            per_pid[pid]={'first_ticks':row['cpu_ticks'],'last_ticks':row['cpu_ticks'],
                'clock_ticks':row['clock_ticks'],'first_elapsed':row['elapsed'],'last_elapsed':row['elapsed']}
        else:
            observed=per_pid[pid]
            require(row['cpu_ticks']>=observed['last_ticks'] and row['clock_ticks']==observed['clock_ticks'],
                '同一PID的CPU计数倒退或计时频率变化')
            observed.update(last_ticks=row['cpu_ticks'],last_elapsed=row['elapsed'])
    for data in per_pid.values():
        data['cpu_seconds_observed']=(data['last_ticks']-data['first_ticks'])/data['clock_ticks']
    return {'resource_records_in_window':len(inside),'resource_available_records':len(available),
        'resource_restart_na_records':len(unavailable),'resource_closing_records_retained':closing,
        'rss_peak_kib':max(observed_rss),'rss_baseline_median_kib':statistics.median(r['rss_kib'] for r in baseline),
        'rss_ending_median_kib':statistics.median(r['rss_kib'] for r in ending),'rss_growth_kib':growth,
        'threads_max_growth':increases['threads'],'fds_max_growth':increases['fds'],
        'cpu_by_pid':per_pid,'cpu_scope':'observed process CPU only; no production SLA'}


def check_faults(directory, result, history, alarms):
    started = result['started_utc_epoch']
    phases = json.loads((directory/'phases.json').read_text())
    schedule = [('long-start',0),('disconnect',300),('normal',310),('broker-stop',600),
        ('broker-restart',660),('gateway-restart',900),('high',1200),('recover',1204),
        ('low',1208),('recover',1212),('nan',1216),('normal-again',1220),('long-end',1800)]
    require(len(phases) == len(schedule), '故障调度阶段缺失或重复')
    for actual, (name, at) in zip(phases, schedule):
        require(actual['name'] == name and
            abs(actual['monotonic']-result['started_monotonic']-at) <= 1,
            '故障调度偏离固定计划：'+name)
    samples = list(history.values())
    points = ('u16','i16','u32','i32','float','swap16','swap32')
    isolation = {}
    for point in points:
        healthy = sorted(stamp(r['sampled_at']) for r in samples if r['device_id']=='device-b'
            and r['point_id']==point and 299 <= stamp(r['sampled_at'])-started <= 311)
        require(len(healthy) >= 20, '设备B故障隔离观测不足')
        gap = max(b-a for a,b in zip(healthy,healthy[1:]))
        require(gap*1000 <= 1000,'设备A断连影响了设备B采样')
        isolation[point] = gap*1000
        failed = [r for r in samples if r['device_id']=='device-a' and r['point_id']==point
            and 301 <= stamp(r['sampled_at'])-started <= 309]
        require(failed and all(r['quality']=='read_error' and r['value'] is None for r in failed),
            '断连未形成明确的无效质量：'+point)
    expected = ((1201,1203,'good',3),(1205,1207,'good',1.5),(1209,1211,'good',-1),
        (1213,1215,'good',1.5),(1217,1219,'invalid_value',None),(1221,1223,'good',1.25))
    for lo,hi,quality,value in expected:
        selected = [r for r in samples if r['device_id']=='device-a' and r['point_id']=='float'
                    and lo <= stamp(r['sampled_at'])-started <= hi]
        require(len(selected)>=5 and all(r['quality']==quality and r['value']==value for r in selected),
            '高/低/无效值或恢复的真实采样不符：'+str(lo))
    fault_events = {}
    for kind,lo,hi,recovered_by,value in (('offline',300,310,315,None),
        ('high',1200,1204,1208,3),('low',1208,1212,1216,-1),('quality',1216,1220,1225,None)):
        selected = [a for a in alarms.values() if a['device_id']=='device-a' and a['kind']==kind
                    and lo <= stamp(a['occurred_at'])-started <= hi]
        require(len(selected)==1,'告警未按注入产生一次：'+kind)
        event = selected[0]
        require(event['recovered_at'] is not None and
            hi <= stamp(event['recovered_at'])-started <= recovered_by and event['trigger_value']==value,
            '告警恢复或触发值不符：'+kind)
        fault_events[kind] = event['alarm_id']
    return {'device_b_isolation_max_gap_ms':isolation,'injected_alarm_ids':fault_events}


def check(directory):
    directory = Path(directory)
    result = json.loads((directory / "results.json").read_text(encoding="utf-8"))
    require(result.get("duration_seconds") == 1800, "运行时长不是1800秒")
    require(float(result.get("observed_duration_seconds", 0)) >= 1800, "实际观测时长不足1800秒")
    started = float(result["started_utc_epoch"])
    started_mono = float(result["started_monotonic"])
    windows = result["normal_windows"]
    require(windows == [[0, 300], [340, 600], [710, 900], [940, 1200], [1260, 1800]], "正常窗口与预定窗口不符")
    require(result.get("recovery_first_seconds", float("inf")) <= 5, "Broker恢复超过5秒")
    require(result.get("frozen_backlog_confirmed_seconds", float("inf")) <= 30, "冻结待发确认超过30秒")
    for key in ("long-normal-restart", "long-final-stop"):
        stop = result.get(key, {})
        require(stop.get("exit_code") == 0 and stop.get("stop_seconds", float("inf")) <= 5, key + "停止失败或超过5秒")

    # Index only compact identities/fields, never retain full history payloads.
    history = {}
    ledger = {}
    alarms = {}
    database,extra_received,tail_result=tail_artifacts(directory)
    with sqlite3.connect(database.resolve().as_uri()+'?mode=ro', uri=True) as db:
        require(db.execute('PRAGMA integrity_check').fetchall() == [('ok',)], '数据库完整性失败')
        require(db.execute('PRAGMA foreign_key_check').fetchall() == [], '数据库外键错误')
        require(db.execute('SELECT count(*) FROM ledger').fetchone()[0] ==
                db.execute('SELECT count(*) FROM history').fetchone()[0], 'ledger/history集合不完整')
        db.row_factory = sqlite3.Row
        for row in db.execute("SELECT l.message_id,l.hash,l.acked,h.payload FROM ledger l JOIN history h ON h.id=l.id"):
            body = json.loads(row["payload"])
            mid = row["message_id"]
            digest = hashlib.sha256(row["payload"].encode("utf-8")).hexdigest()
            require(body.get("message_id") == mid and digest == row["hash"], "ledger身份或payload hash不符: " + mid)
            history[mid] = body
            ledger[mid] = (row["hash"], bool(row["acked"]))
        for raw, in db.execute("SELECT payload FROM alarm_events"):
            body = json.loads(raw)
            alarms[body["alarm_id"]] = body
    require(all(acked for _,acked in ledger.values()),'仍有未完成本地确认的消息，须保留尾部并真实重启补传')

    received_total = 0
    received_ids = set()
    duplicates = 0
    normal_receive_delays = []
    for item in (row for path in [directory/'received.jsonl',*extra_received] for row in rows(path)):
        received_total += 1
        payload_raw = item.get("payload")
        payload = json.loads(payload_raw) if isinstance(payload_raw, str) else payload_raw
        mid = payload.get("message_id") or item.get("message_id")
        require(mid, "MQTT接收记录缺message_id")
        if mid in received_ids:
            duplicates += 1
        else:
            received_ids.add(mid)
        require(mid in history, "MQTT收到数据库中不存在的message_id: " + mid)
        require(payload == history[mid], "MQTT payload与history不符: " + mid)
        raw_bytes = payload_raw.encode("utf-8") if isinstance(payload_raw, str) else json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
        require(mid in ledger and ledger[mid][0] == hashlib.sha256(raw_bytes).hexdigest(), "MQTT payload与ledger hash不符: " + mid)
        delay = float(item['received_utc'])-stamp(payload['sampled_at'])
        elapsed = stamp(payload["sampled_at"]) - started
        if any(a <= elapsed <= b for a, b in windows):
            normal_receive_delays.append(delay)
    require(received_ids == set(history), "MQTT去重message_id集合与history不一致")
    faults = check_faults(directory,result,history,alarms)

    alarm_raw = {}
    committed_at = {}
    for item in rows(directory / "committed-alarms.jsonl"):
        for alarm in item["rows"]:
            aid = alarm["alarm_id"]
            if aid not in alarm_raw:
                alarm_raw[aid] = alarm
                committed_at[aid] = float(item["observed_utc_ms"])
            require(aid in alarms, "已提交告警在数据库中不存在: " + aid)
            for key in ("alarm_id", "device_id", "point_id", "kind", "occurred_at", "trigger_value"):
                require(alarm.get(key) == alarms[aid].get(key), "告警发生字段不符: " + aid + "/" + key)
    require(set(alarm_raw) == set(alarms), "已提交告警alarm_id集合不一致")

    # Sample intervals grouped per device/point, only during predefined healthy windows.
    samples = {}
    for mid, body in history.items():
        t = stamp(body["sampled_at"])
        elapsed = t - started
        if any(a <= elapsed <= b for a, b in windows):
            key = (body["device_id"], body["point_id"])
            samples.setdefault(key, []).append(t)
    period_errors = []
    max_gaps = {}
    require(set(samples) == {(dev, point) for dev in ('device-a','device-b')
        for point in ('u16','i16','u32','i32','float','swap16','swap32')}, '未覆盖全部14点')
    for key, points in samples.items():
        points.sort()
        period = 0.2 if key[0] == "device-a" else 0.5
        for lo, hi in windows:
            window_points = [t for t in points if lo <= t - started <= hi]
            gaps = [b - a for a, b in zip(window_points, window_points[1:])]
            require(len(gaps) >= int((hi-lo)/period*.8), '正常窗口采样覆盖不足')
            require(pct95([abs(g-period)*1000 for g in gaps]) <= 150,
                    '单点窗口周期误差超标：'+str((key,lo,hi)))
            period_errors.extend(abs(g - period) * 1000 for g in gaps)
            if gaps:
                require(max(gaps) * 1000 <= 1000, "健康设备采样间隔超过1000ms: " + "/".join(key))
    require(period_errors and pct95(period_errors) <= 150, "采样周期p95误差超过150ms")
    require(normal_receive_delays and max(normal_receive_delays) <= 2, "正常接收延迟超过2秒")

    resource = check_resources(directory)

    # Long GUI streams are consumed one JSON line at a time. Distinguish process restarts in dedup keys.
    heartbeat, actions, display = [], [], []
    visible_alarms = {}
    live_index = {(body['device_id'],body['point_id'],body['sampled_at'],str(body['sequence'])):body
                  for body in history.values()}
    gui_count = 0
    for folder in (directory / "long-before-restart", directory / "long-after-restart"):
        path = folder / "gui-observations.jsonl.gz"
        require(path.exists(), "缺少压缩GUI观察: " + str(path))
        seen = set()
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            for line in stream:
                if not line.strip():
                    continue
                row = json.loads(line); gui_count += 1
                require(not row.get("error"), "GUI断言失败")
                snapshot = row['snapshot']
                require(not snapshot['fatal'],'长测核心出现致命错误')
                require(0 <= snapshot['queue_depth'] <= snapshot['queue_capacity'],'队列越过有界容量')
                require(snapshot['dropped_oldest']==0 and snapshot['persist_rejected']==0,
                        '长测出现内存队列丢弃或拒绝持久化')
                heartbeat.append(float(row["heartbeat_ms"]))
                require(float(row["heartbeat_ms"]) <= 500, "GUI心跳超过500ms")
                require(float(row["query_ms"]) <= 2000 and float(row["export_ms"]) <= 2000, "查询或导出超过2秒")
                if "action_ms" in row: actions.append(float(row["action_ms"]))
                for cell in row.get("live_cells", []):
                    if cell.get("quality") != "good": require(cell.get("value") == "—", "无效实时值显示为数字")
                    seq = cell.get("sequence")
                    if not seq or seq == "0" or not cell.get("sampled_at"): continue
                    key = (row.get("process_id", folder.name), cell.get("device_id"), cell.get("point_id"), seq)
                    if key not in seen:
                        seen.add(key)
                        source = live_index.get((cell['device_id'],cell['point_id'],cell['sampled_at'],str(seq)))
                        require(source is not None,'实时表格采样在持久化集合中不存在')
                        require(cell['quality'] == source['quality'],'实时表格质量与采样不符')
                        if source['value'] is not None:
                            require(float(cell['value']) == source['value'],'实时表格数值与采样不符')
                        delay = float(row["observed_utc_ms"]) - stamp(cell["sampled_at"]) * 1000
                        display.append(delay)
                    if cell.get("message_id"): require(cell["message_id"] in history, "GUI显示未知message_id")
                for cell in row.get("alarms_cells", []):
                    visible_alarms.setdefault(cell["alarm_id"], float(row["observed_utc_ms"]))
                require(len(row.get("history", [])) == len(row.get("history_cells", [])), "历史实际表格行数不符")
                for source, cells in zip(row.get("history", []), row.get("history_cells", [])):
                    if source.get("message_id"):
                        require(source["message_id"] in history and history[source["message_id"]] == source, "GUI历史行与SQLite不符")
                        time_field = "sampled_at"
                    else:
                        aid = source.get("alarm_id")
                        require(aid in alarms, "GUI告警历史未知alarm_id")
                        for field in ("device_id", "point_id", "occurred_at", "kind", "trigger_value"):
                            require(source.get(field) == alarms[aid].get(field), "GUI告警发生字段与SQLite不符")
                        time_field = "occurred_at"
                    require(row["selected_start"] <= source[time_field] <= row["selected_end"], "GUI历史时间过滤错误")
                    if row.get("selected_device"): require(source["device_id"] == row["selected_device"], "GUI历史设备过滤错误")
                    if row.get("selected_point"): require(source["point_id"] == row["selected_point"], "GUI历史点位过滤错误")
                    for key, value in source.items():
                        shown = cells[key]
                        if value is None: require(shown == "—", "历史空值显示错误")
                        elif isinstance(value, (int, float)): require(float(shown) == value, "历史数值显示错误")
                        elif isinstance(value, str): require(shown == value, "历史字符串显示错误")
    require(gui_count > 0 and pct95(heartbeat) <= 200, "GUI观察缺失或心跳p95超200ms")
    require(actions and pct95(actions) <= 200 and max(actions) <= 500, "GUI操作反馈超标")
    require(display and max(display) <= 1000, "GUI采样显示超过1秒")
    alarm_delays = []
    for aid, committed in committed_at.items():
        require(aid in visible_alarms, "已提交活动告警未显示: " + aid)
        alarm_delays.append(visible_alarms[aid] - committed)
    require(alarm_delays and max(alarm_delays) <= 1500, "已提交活动告警显示超过1.5秒")

    frozen = json.loads((directory / "frozen-backlog.json").read_text(encoding="utf-8"))
    frozen_ids = {pair[1] for pair in frozen}
    require(frozen_ids <= received_ids, "冻结待发集合未全部收到")
    for folder in (directory / "long-before-restart", directory / "long-after-restart"):
        for page in folder.glob("page-*.json"):
            source = json.loads(page.read_text(encoding="utf-8")); csv_path = page.with_suffix(".csv")
            require(csv_path.exists(), "缺少CSV: " + str(csv_path))
            require(csv_path.read_bytes().startswith(b"\xef\xbb\xbf"), "CSV缺BOM")
            with csv_path.open(encoding="utf-8-sig", newline="") as f: exported = list(csv.DictReader(f))
            require(len(source) == len(exported), "CSV行数不符")
            for obj, row in zip(source, exported):
                mid = obj.get("message_id")
                if mid: require(mid in history and history[mid] == obj, "CSV历史与SQLite不符")
                aid = obj.get("alarm_id")
                if aid:
                    require(aid in alarms, "CSV告警与SQLite不符")
                    for field in ("device_id", "point_id", "occurred_at", "kind", "trigger_value"):
                        require(obj.get(field) == alarms[aid].get(field), "CSV告警发生字段不符")
                for key, value in row.items():
                    actual = obj.get(key[:-4] if key.endswith("_utc") else key)
                    if actual is None: require(value == "", "CSV空值不符")
                    elif isinstance(actual, (int, float)): require(float(value) == actual, "CSV数值不符")
                    else: require(value == ("'" + actual if actual and actual[0] in "=+-@" else actual), "CSV字段不符")
    require(alarm_raw.keys() <= visible_alarms.keys(), "已提交活动告警未显示")
    failure_checks = 0
    for folder in (directory / "long-before-restart", directory / "long-after-restart"):
        path = folder / "gui-observations.jsonl.gz"
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                if row.get("export_failure_checked"):
                    require(row.get("export_failure_path") in row.get("message", ""), "导出失败提示未保留目标路径")
                    failure_checks += 1
    require(failure_checks > 0, "未覆盖CSV导出失败路径提示")
    page_count = sum(1 for folder in (directory / "long-before-restart", directory / "long-after-restart") for _ in folder.glob("page-*.json"))
    require(page_count >= 5, "历史查询/导出页数不足")
    checked = {"status": "PASS", "history_ids": len(history), "received_raw": received_total,
        "received_unique": len(received_ids), "duplicates": duplicates, "gui_rows": gui_count,
        **resource,
        "heartbeat_max_ms":max(heartbeat),"heartbeat_p95_ms":pct95(heartbeat),
        "action_max_ms":max(actions),"action_p95_ms":pct95(actions),
        "sample_display_max_ms":max(display),"alarm_display_max_ms":max(alarm_delays),
        "normal_receive_max_seconds":max(normal_receive_delays),"period_error_p95_ms":pct95(period_errors),
        "csv_pages":page_count,"ledger_pending":sum(not acked for _,acked in ledger.values()),
        "faults":faults,**tail_result,"cpu_ticks": "recorded_only"}
    (directory/'check-result.json').write_text(json.dumps(checked,ensure_ascii=False,indent=2)+'\n')
    return checked


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(check(args.evidence_dir), ensure_ascii=False))
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
