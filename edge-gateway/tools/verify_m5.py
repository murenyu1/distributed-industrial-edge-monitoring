#!/usr/bin/env python3
"""M5 fixed 1800-second integration, lossless GUI capture and owned cleanup."""
import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import select
import shutil
import socket
import sqlite3
import sys
import threading
import time

from verify_m0 import ROOT, Checks, save_json, verify_archives
from verify_m1 import require
from verify_m4 import GuiScenario

NORMAL_WINDOWS = [[0,300],[340,600],[710,900],[940,1200],[1260,1800]]


class ObservationCapture:
    def __init__(self, linux, evidence):
        self.linux, self.evidence = linux, evidence
        linux.mkdir(); evidence.mkdir()
        self.pipe = linux/'gui-observations.jsonl'
        os.mkfifo(self.pipe)
        self.fd = os.open(self.pipe, os.O_RDWR | os.O_NONBLOCK)
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.latest = None
        self.error = None
        self.rows = self.raw_bytes = 0
        self.thread = threading.Thread(target=self.consume, daemon=True)
        self.thread.start()

    def consume(self):
        pending = b''
        try:
            with gzip.open(self.evidence/'gui-observations.jsonl.gz','wb',compresslevel=1) as output:
                while True:
                    ready,_,_ = select.select([self.fd],[],[],.05)
                    if not ready:
                        if self.stopping.is_set(): break
                        continue
                    chunk = os.read(self.fd,65536)
                    if not chunk: continue
                    output.write(chunk); self.raw_bytes += len(chunk)
                    pending += chunk
                    lines = pending.split(b'\n'); pending = lines.pop()
                    require(len(pending) <= 8*1024*1024,'GUI单行超过8MiB格式边界')
                    for line in lines:
                        parsed = json.loads(line)
                        require(isinstance(parsed,dict),'GUI观测不是JSON对象')
                        with self.lock: self.latest = parsed
                        self.rows += 1
                require(not pending,'GUI原始观测末行不完整')
        except Exception as error: self.error = str(error)
        finally: os.close(self.fd)

    def snapshot(self):
        require(self.error is None,'GUI原始观测保存失败：'+str(self.error))
        with self.lock:
            if self.latest is None: return None
            source = self.latest['snapshot']
            return {key:source.get(key) for key in ('sampled','committed','acknowledged','pending',
                'queue_depth','queue_capacity','history','mqtt_connected','fatal','dropped_oldest','stop_dropped')}

    def finish(self):
        self.stopping.set(); self.thread.join(timeout=3)
        require(not self.thread.is_alive(),'观测读取线程未在3秒内退出')
        require(self.error is None,'GUI原始观测保存失败：'+str(self.error))
        require(self.rows > 0,'没有GUI原始观测')
        for path in self.linux.iterdir():
            if path != self.pipe and path.is_file(): shutil.copy2(path,self.evidence/path.name)
        save_json(self.evidence/'capture.json',{'rows':self.rows,'raw_bytes':self.raw_bytes,
            'gzip_bytes':(self.evidence/'gui-observations.jsonl.gz').stat().st_size,
            'format':'lossless original JSONL bytes, gzip level 1'})


class LongScenario(GuiScenario):
    def __init__(self,build,directory,state):
        super().__init__(build,directory,state)
        self.config = json.loads((ROOT/'config/gateway.m5.json').read_text(encoding='utf-8-sig'))
        self.config['storage']['path'] = str(state/'gateway.db')
        self.run_id = self.config['gateway_id'] = 'm5-verification'
        save_json(self.config_path,self.config)
        self.capture = None
        self.monitor_stop = threading.Event()
        self.monitor_error = None
        self.monitor = None

    def read_messages(self):
        try:
            with (self.directory/'received.jsonl').open('w') as output:
                for line in self.subscriber.stdout:
                    entry = {'received_utc':time.time(),'received_monotonic':time.monotonic(),
                        'payload':line.rstrip('\n'),'message':json.loads(line)}
                    output.write(json.dumps(entry)+'\n'); output.flush()
                    with self.lock: self.messages.append(entry)
        except Exception as error: self.reader_errors.append(str(error))

    def start_gui(self,name,seconds=1860):
        self.stop_file = self.state/(name+'.stop')
        self.capture = ObservationCapture(self.state/name,self.directory/name)
        self.gateway = self.launch(name,['env','QT_QPA_PLATFORM=offscreen',self.build/'test_gui',
            self.config_path,self.capture.linux,str(seconds),self.stop_file])
        self.gateway_log = self.directory/(name+'.log')

    def stop_gui(self,name):
        super().stop_gui(name)
        self.capture.finish(); self.capture = None

    def resource_monitor(self):
        try:
            next_tick = self.started
            with (self.directory/'resources.jsonl').open('w') as output:
                while not self.monitor_stop.is_set():
                    elapsed = time.monotonic()-self.started
                    process = self.gateway
                    row = {'elapsed':elapsed,'observed_utc':time.time(),
                        'pid':process.pid if process else None,'available':False}
                    if process and process.poll() is None:
                        try:
                            status = {line.split(':',1)[0]:line.split(':',1)[1].strip()
                                for line in Path(f'/proc/{process.pid}/status').read_text().splitlines() if ':' in line}
                            stat = Path(f'/proc/{process.pid}/stat').read_text().rsplit(')',1)[1].split()
                            row.update(available=True,rss_kib=int(status['VmRSS'].split()[0]),
                                threads=int(status['Threads']),fds=len(list(Path(f'/proc/{process.pid}/fd').iterdir())),
                                cpu_ticks=int(stat[11])+int(stat[12]),clock_ticks=os.sysconf('SC_CLK_TCK'))
                        except (FileNotFoundError,ProcessLookupError): row['reason']='process exited during observation'
                    else: row['reason']='normal restart or process unavailable'
                    capture = self.capture
                    if capture: row['snapshot'] = capture.snapshot()
                    output.write(json.dumps(row)+'\n'); output.flush()
                    next_tick += 1
                    self.monitor_stop.wait(max(0,next_tick-time.monotonic()))
        except Exception as error: self.monitor_error = str(error)

    def complete_tail(self):
        """Close the durable set after GUI stop using the existing transport driver."""
        with sqlite3.connect((self.state/'gateway.db').as_uri()+'?mode=ro',uri=True) as db:
            pending=[dict(zip(('id','message_id','hash','payload','outbox_state'),row)) for row in db.execute(
                'SELECT l.id,l.message_id,l.hash,h.payload,o.state FROM ledger l JOIN history h ON h.id=l.id '
                'JOIN outbox o ON o.id=l.id WHERE l.acked=0 ORDER BY l.id')]
            metadata=dict(db.execute('SELECT key,value FROM metadata'))
        if not pending:return {'pending_before':0,'pending_after':0}
        folder=self.directory/('post-stop-replay-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ'))
        folder.mkdir()
        config=json.loads(json.dumps(self.config));config['schema_version']=3;config.pop('alarm',None)
        save_json(folder/'config-replay.json',config)
        ids={row['message_id'] for row in pending}
        before_received={r['message']['message_id'] for r in self.records()}
        for row in pending:row['already_received_before_replay']=row['message_id'] in before_received
        result={'status':'FAIL','before':{'pending':pending,'gateway_id':metadata['gateway_id'],
            'database_uuid':metadata['database_uuid']},'received_log_scope':'subset_of_main',
            'network_scope':'uses original owned broker/subscriber; no extra sampling'}
        driver=None
        try:
            start=time.monotonic();result['started_monotonic']=start
            driver=self.launch('post-stop-transport',[self.build/'m2_driver','run',folder/'config-replay.json'])
            self.gateway=driver
            def received():return [r for r in self.records(start) if r['message']['message_id'] in ids]
            self.until(lambda:bool(received()),max(.001,5-(time.monotonic()-start)),
                       '停止尾部重启5秒内未收到首条消息')
            first=min(r['received_monotonic'] for r in received())-start
            require(first<=5,'停止尾部首次补传超过5秒')
            while any(row[1] in ids for row in self.frozen_pending(start+30)):
                require(time.monotonic()-start<=30,'停止尾部30秒内未全部本地确认')
                require(driver.poll() is None and not self.reader_errors,'停止尾部传输进程/订阅器异常')
                time.sleep(.01)
            ack_seconds=time.monotonic()-start
            require(ack_seconds<=30,'停止尾部本地确认观察超过30秒')
            self.until(lambda:{r['message']['message_id'] for r in received()}==ids,
                       max(.001,30-(time.monotonic()-start)),'停止尾部接收集合不完整')
            captured=received()
            last=max(r['received_monotonic'] for r in captured)-start
            require(last<=30,'停止尾部全部接收超过30秒')
            code,seconds=self.stop(driver,5);self.gateway=None
            require(code==0 and seconds<=5,'停止尾部传输器未正常停止')
            result['driver_stop']={'exit_code':code,'stop_seconds':seconds,'pid':driver.pid}
            with (folder/'received.jsonl').open('w',encoding='utf-8') as output:
                for record in captured:output.write(json.dumps(record,ensure_ascii=False)+'\n')
            with sqlite3.connect((self.state/'gateway.db').as_uri()+'?mode=ro',uri=True) as db:
                with sqlite3.connect(folder/'after-replay.db') as backup:db.backup(backup)
            result['replay']={'first_received_seconds':first,'all_tail_received_seconds':last,
                'all_acked_seconds':ack_seconds,'within_first_5s':first<=5,'within_all_30s':last<=30}
            result['status']='PASS'
            save_json(folder/'tail-replay.json',result)
            save_json(self.directory/'tail-replay-index.json',{'directory':folder.name})
            from check_m5 import tail_artifacts
            _,_,checked=tail_artifacts(self.directory)
            return checked
        except Exception as error:
            result['status']='FAIL';result['error']=str(error)
            save_json(folder/'tail-replay.json',result)
            raise
        finally:
            if driver and driver.poll() is None:self.stop(driver,5)
            self.gateway=None

    def execute_long(self,duration):
        require(duration == 1800,'M5时长必须为批准的1800秒')
        for port in (15020,15021,18883,18884,18885):
            with socket.socket() as probe: probe.bind(('127.0.0.1',port))
        self.simulator(0); self.simulator(1); self.start_broker(); self.subscribe()
        self.start_gui('long-before-restart')
        self.started = time.monotonic()
        self.results.update(started_monotonic=self.started,started_utc_epoch=time.time(),
            duration_seconds=duration,normal_windows=NORMAL_WINDOWS,
            resource_subject='test_gui process hosting production Window/Runtime and automation')
        self.monitor = threading.Thread(target=self.resource_monitor,daemon=True); self.monitor.start()
        self.phase('long-start'); actions = set(); frozen_ids = set(); restarted = None
        schedule = ((300,'disconnect'),(310,'normal'),(600,'broker-stop'),(660,'broker-restart'),
            (900,'gateway-restart'),(1200,'high'),(1204,'recover'),(1208,'low'),
            (1212,'recover'),(1216,'nan'),(1220,'normal-again'))
        try:
            while time.monotonic()-self.started < duration:
                require(self.gateway.poll() is None,'长时网关提前退出')
                require(not self.reader_errors,'MQTT订阅读取失败')
                require(self.monitor_error is None,'资源采集线程失败：'+str(self.monitor_error))
                self.capture.snapshot(); self.observe_alarms()
                elapsed = time.monotonic()-self.started
                for at,action in schedule:
                    if elapsed < at or at in actions: continue
                    actions.add(at); self.phase(action)
                    if action == 'broker-stop':
                        code,seconds = self.stop(self.broker,5)
                        require(code == 0 and seconds <= 5,'Broker未正常停止')
                    elif action == 'broker-restart':
                        frozen = self.frozen_pending(); require(frozen,'60秒停Broker未形成待发集合')
                        save_json(self.directory/'frozen-backlog.json',frozen)
                        frozen_ids = {row[1] for row in frozen}
                        restarted = time.monotonic(); self.results['broker_restarted_monotonic'] = restarted
                        self.start_broker(); self.subscribed()
                    elif action == 'gateway-restart':
                        self.stop_gui('long-normal-restart'); self.start_gui('long-after-restart')
                    else: self.mode(0,'normal' if action == 'normal-again' else action)
                if restarted is not None and 'frozen_backlog_confirmed_seconds' not in self.results:
                    matching = [r for r in self.records(restarted) if r['message']['message_id'] in frozen_ids]
                    if matching and 'recovery_first_seconds' not in self.results:
                        self.results['recovery_first_seconds'] = min(r['received_monotonic'] for r in matching)-restarted
                        require(self.results['recovery_first_seconds'] <= 5,'冻结集合首次补传超过5秒')
                    require(matching or time.monotonic()-restarted <= 5,'恢复5秒内未收到冻结集合')
                    remaining = self.frozen_pending(restarted+30)
                    if not any(row[1] in frozen_ids for row in remaining):
                        seconds = time.monotonic()-restarted
                        require(seconds <= 30,'冻结集合本地确认超过30秒')
                        self.results['frozen_backlog_confirmed_seconds'] = seconds
                        require(any(r['message']['message_id'] not in frozen_ids for r in self.records(restarted)),
                            '补传期间没有接收新采样')
                    require(time.monotonic()-restarted <= 30 or 'frozen_backlog_confirmed_seconds' in self.results,
                        '冻结集合30秒内未全部确认')
                time.sleep(.05)
            self.results['observed_duration_seconds'] = time.monotonic()-self.started
            self.phase('long-end')
            self.monitor_stop.set()
            if self.monitor:self.monitor.join(timeout=3)
            require(not self.monitor.is_alive() and self.monitor_error is None,'资源线程未正常结束')
            self.stop_gui('long-final-stop')
            require(self.results.get('recovery_first_seconds',999) <= 5,'缺少补传证据')
            require(self.results.get('frozen_backlog_confirmed_seconds',999) <= 30,'缺少冻结确认集合证据')
            with sqlite3.connect(f'file:{self.state/"gateway.db"}?mode=ro',uri=True) as db:
                with sqlite3.connect(self.directory/'snapshot.db') as backup: db.backup(backup)
            self.results['tail_completion']=self.complete_tail()
        finally:
            self.monitor_stop.set()
            if self.monitor: self.monitor.join(timeout=3)
            save_json(self.directory/'results.json',self.results)

    def cleanup(self):
        self.monitor_stop.set()
        if self.monitor: self.monitor.join(timeout=3)
        errors = super().cleanup()
        if self.capture:
            try: self.capture.finish()
            except Exception as error: errors.append(str(error))
            self.capture = None
        if self.monitor and self.monitor.is_alive(): errors.append('资源线程未退出')
        if self.monitor_error: errors.append(self.monitor_error)
        return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('build','state','evidence'): parser.add_argument('--'+name+'-dir',type=Path,required=True)
    parser.add_argument('--duration-seconds',type=int,default=1800)
    args = parser.parse_args()
    build,state = args.build_dir.resolve(),args.state_dir.resolve()
    require(build.parent == Path('/home/rainwood/build/industrial-gateway/m5') and
        re.fullmatch(r'clean-\d{8}T\d{6}\.\d{3}Z',build.name),'必须使用M5批准的clean-UTC目录')
    require(state == Path('/home/rainwood/.local/state/industrial-gateway/m5'),'状态目录不在批准范围')
    require(args.duration_seconds == 1800,'不能缩短M5时长')
    directory = args.evidence_dir.resolve()/('verification-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ'))
    directory.mkdir(parents=True); state = state/directory.name; state.mkdir(parents=True)
    checks = Checks(directory); scenario = None; summary = {'status':'FAIL'}
    try:
        require(not build.exists(),'干净构建目录已存在；保留旧目录并重新冻结新UTC目录')
        save_json(directory/'clean-build.json',{'build':str(build),'existed_before_configure':False})
        save_json(directory/'environment.json',{'platform':platform.platform(),'python':sys.version,
            'os_release':Path('/etc/os-release').read_text(),'uid':os.getuid(),'state':str(state),'build':str(build)})
        summary['archives_before'] = verify_archives()
        checks.run('configure',['cmake','-S',str(ROOT),'-B',str(build),'-G','Ninja',
            '-DCMAKE_BUILD_TYPE=Debug','-DBUILD_TESTING=ON','-DGATEWAY_SANITIZER=none'])
        checks.run('build',['cmake','--build',str(build),'--parallel','3'],timeout=300)
        checks.run('ctest',['ctest','--test-dir',str(build),'--output-on-failure'])
        manifest = [{'path':p.relative_to(ROOT).as_posix(),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
            for folder in ('src','include','tests','tools','config') for p in sorted((ROOT/folder).rglob('*'))
            if p.is_file() and '__pycache__' not in p.parts]
        manifest.append({'path':'CMakeLists.txt','sha256':hashlib.sha256((ROOT/'CMakeLists.txt').read_bytes()).hexdigest()})
        save_json(directory/'source-manifest.json',manifest)
        scenario = LongScenario(build,directory,state); scenario.execute_long(args.duration_seconds)
        summary['archives_after'] = verify_archives()
    except Exception as error:
        summary['error'] = str(error); print('M5检查失败：'+str(error),file=sys.stderr,flush=True)
    finally:
        if scenario:
            errors = scenario.cleanup()
            if errors: summary['cleanup_errors'] = errors
        if 'error' not in summary and not summary.get('cleanup_errors'):
            try:
                from check_m5 import check
                summary['verification'] = check(directory); summary['status'] = 'PASS'
            except Exception as error: summary['error'] = str(error)
        save_json(directory/'summary.json',summary)
        save_json(args.evidence_dir.resolve()/'latest-verification.json',{'directory':directory.name,'status':summary['status']})
    print(json.dumps({'status':summary['status'],'directory':str(directory)},ensure_ascii=False),flush=True)
    return 0 if summary['status'] == 'PASS' else 1


if __name__ == '__main__': sys.exit(main())
