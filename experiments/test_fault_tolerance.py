import os, sys, time, json, subprocess, sqlite3, hashlib, signal, shutil, httpx
REPO = sys.argv[1]; T = "/tmp/p2run"; shutil.rmtree(T, ignore_errors=True); os.makedirs(T)
cfg = open(f"{REPO}/config.yaml").read().replace("interval_sec: 3","interval_sec: 1").replace("suspect_timeout_sec: 7","suspect_timeout_sec: 3").replace("dead_timeout_sec: 12","dead_timeout_sec: 5").replace("scrubbing_interval_sec: 30","scrubbing_interval_sec: 4")
cfg += "\n" ; cfg = cfg.replace("max_concurrent_replications: 3","max_concurrent_replications: 3\n  repair_scan_interval_sec: 2")
open(f"{T}/config.yaml","w").write(cfg)
DB=f"{T}/meta.db"; base=dict(os.environ, DFS_CONFIG_PATH=f"{T}/config.yaml", CONTROLLER_DB_PATH=DB, PYTHONPATH=REPO)
procs={}
def start(name, port, extra):
    log=open(f"{T}/{name}.log","a")
    procs[name]=subprocess.Popen([sys.executable,"-m","uvicorn",f"{'controller' if name=='ctl' else 'storage_node'}.main:app","--port",str(port),"--log-level","warning"],cwd=REPO,env=dict(base,**extra),stdout=log,stderr=log)
def node_env(i): return dict(NODE_ID=f"node{i}",HOST_ID=f"machine-{i}",NODE_URL=f"http://127.0.0.1:{8000+i}",CONTROLLER_URL="http://127.0.0.1:8000",DISKS=f"disk1:{T}/n{i}d1,disk2:{T}/n{i}d2")
def kill(name): procs[name].send_signal(signal.SIGKILL); procs[name].wait()
start("ctl",8000,{}); time.sleep(2)
for i in range(1,6): start(f"n{i}",8000+i,node_env(i))
time.sleep(3)
st=lambda: httpx.get("http://127.0.0.1:8000/cluster/status").json()
print("nodes:", st()["nodes_by_state"])
# seed: 1 arquivo, 3 chunks, N=3 em node1..3
db=sqlite3.connect(DB); now="2026-11-17T00:00:00"
db.execute("INSERT INTO files VALUES ('f1','/a.bin',300,'x',0,3,'INTEGRO',?,?)",(now,now))
for k in range(3):
    data=os.urandom(100); h=hashlib.sha256(data).hexdigest(); cid=f"c{k}"
    db.execute("INSERT INTO chunks VALUES (?,?,?,?,?)",(cid,'f1',k,100,h))
    for i in (1,2,3):
        d=f"disk{1+k%2}"
        r=httpx.put(f"http://127.0.0.1:{8000+i}/chunks/{cid}",content=data,headers={"X-Disk-Id":d,"X-Expected-Hash":h}); assert r.status_code==200,r.text
        db.execute("INSERT INTO chunk_replicas VALUES (?,?,?, 'ACTIVE', NULL)",(cid,f"node{i}",d))
db.commit()
def live():
    q="""SELECT c.chunk_id, GROUP_CONCAT(r.node_id||':'||r.disk_id||':'||r.status) FROM chunks c JOIN chunk_replicas r ON r.chunk_id=c.chunk_id JOIN storage_nodes n ON n.node_id=r.node_id WHERE n.state IN ('VIVO','SUSPEITO') AND r.status='ACTIVE' GROUP BY c.chunk_id"""
    return {a:sorted(b.split(',')) for a,b in sqlite3.connect(DB).execute(q)}
def fstate(): return sqlite3.connect(DB).execute("SELECT state FROM files").fetchone()[0]
def hosts_ok(m): return all(len({x.split(':')[0] for x in v})==len(v) for v in m.values())
ok=True
def check(name,cond):
    global ok; print(("PASS " if cond else "FAIL ")+name); ok&=bool(cond)

print("== T1: falha do node1"); kill("n1"); t0=time.time()
for _ in range(60):
    time.sleep(0.5); m=live()
    if all(len(v)==3 and not any(x.startswith("node1:") for x in v) for v in m.values()) and fstate()=="INTEGRO" and st()["replication"]["last_recovery"]: break
print("  recuperado em %.1fs"%(time.time()-t0), m)
check("3 réplicas vivas por chunk após falha", all(len(v)==3 for v in m.values()))
check("sem repetir máquina", hosts_ok(m))
check("arquivo INTEGRO", fstate()=="INTEGRO")
check("last_recovery registrado", st()["replication"]["last_recovery"] is not None)
# dados realmente copiados?
for c,v in m.items():
    for x in v:
        n,d,_=x.split(':'); check(f"bloco {c} legível em {n}/{d}", httpx.get(f"http://127.0.0.1:{8000+int(n[4:])}/chunks/{c}",params={"disk_id":d}).status_code==200)

print("== T2: node1 volta -> blocos obsoletos apagados"); start("n1",8001,node_env(1)); time.sleep(4)
left=[f for f in os.listdir(f"{T}/n1d1")+os.listdir(f"{T}/n1d2") if f.endswith('.chunk')]
check("node1 apagou blocos obsoletos", left==[])
check("node1 VIVO", any(n["node_id"]=="node1" and n["state"]=="VIVO" for n in st()["nodes"]))
check("continua 3 réplicas", all(len(v)==3 for v in live().values()))

print("== T3: corrupção silenciosa (scrubbing)")
m=live(); n,d,_=m["c0"][0].split(':')
p=f"{T}/n{n[4:]}d{d[4:]}/c0.chunk"; open(p,"wb").write(b"lixo"*25)
time.sleep(10); m2=live()
check("c0 recuperou 3 réplicas", len(m2["c0"])==3)
check("réplica corrompida substituída", m["c0"][0] not in m2["c0"] or os.path.exists(p) and hashlib.sha256(open(p,'rb').read()).hexdigest()!=hashlib.sha256(b"lixo"*25).hexdigest())
check("sem repetir máquina", hosts_ok(m2))

print("== T4: drain do node2")
r=httpx.post("http://127.0.0.1:8000/cluster/drain/node2").json(); print("  ",r)
for _ in range(30):
    time.sleep(0.5); g=httpx.get("http://127.0.0.1:8000/cluster/drain/node2").json()
    if g["completed"]: break
print("  ",g)
check("drain concluído", g["completed"])
m=live(); check("nenhuma réplica no node2", not any(x.startswith("node2:") for v in m.values() for x in v))
check("3 réplicas após drain", all(len(v)==3 for v in m.values()))
check("discos do node2 vazios", not [f for f in os.listdir(f"{T}/n2d1")+os.listdir(f"{T}/n2d2") if f.endswith('.chunk')])
check("ESVAZIANDO preservado no heartbeat", any(n["node_id"]=="node2" and n["state"]=="ESVAZIANDO" for n in st()["nodes"]))

print("== T5: só 3 nós aceitam (node2 drenado, mata node3) -> SUB_REPLICADO ou recupera")
kill("n3"); time.sleep(9); m=live()
print("  ",m, fstate())
check("sem repetir máquina quando há máquinas", hosts_ok(m))
s=st(); print("  status:", json.dumps(s["replication"])[:400])
check("arquivo SUB_REPLICADO ou INTEGRO coerente", (fstate()=="INTEGRO") == all(len(v)>=3 for v in m.values()))

print("== T7: falha de DISCO isolado (disco some do heartbeat)")
m=live(); n,d,_=sorted(x for v in m.values() for x in v)[-1].split(':')
others=[x["disk_id"] for x in st()["disks"] if x["node_id"]==n and x["disk_id"]!=d]
httpx.post("http://127.0.0.1:8000/cluster/heartbeat",json={"node_id":n,"disks":[{"disk_id":o,"total_bytes":1<<30,"used_bytes":0} for o in others]})
time.sleep(0.3)
print("   falhou", n, d, "-> min_live:", st()["replicas"])
time.sleep(6); m=live(); print("  ",m)
check("DISK_FAILED registrado", "DISK_FAILED" in open(f"{T}/ctl.log").read())
check("3 réplicas após falha de disco", all(len(v)==3 for v in m.values()))
check("métrica min_live_replicas == 3", st()["replicas"]["min_live_replicas"]==3)

print("== T6: reinício do controlador (RF10)"); kill("ctl"); start("ctl",8000,{}); time.sleep(4)
check("status ok após reinício", httpx.get("http://127.0.0.1:8000/cluster/status").status_code==200)
for p in procs.values(): p.kill()
print("RESULTADO:", "TUDO OK" if ok else "FALHAS")
