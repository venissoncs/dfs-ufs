"""Regressões da Parte 1, com bancos e discos temporários (sem tocar no cluster local)."""
import hashlib
from contextlib import contextmanager
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient
import httpx
from typer.testing import CliRunner

from controller import database
from controller.main import app
from controller.write_manager import expire_writes
from storage_node import disk_manager
from client.cli import app as cli_app


@contextmanager
def db():
    conn = database.get_connection()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


class Part1Regressions(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="dfs_part1_")
        self.root = Path(self.tmp.name)
        self.old_db = database.DB_PATH
        database.DB_PATH = str(self.root / "metadata.db")
        cfg = self.root / "config.yaml"
        cfg.write_text("replication_factor: 3\nwrite_quorum: 2\nallow_under_replicated_writes: true\nencryption:\n  enabled: false\nstorage:\n  repair_scan_interval_sec: 0.1\n", encoding="utf-8")
        self.env = patch.dict(os.environ, {"DFS_CONFIG_PATH": str(cfg), "DISKS": f"disk1:{self.root / 'disk1'}"})
        self.env.start()
        database.init_db()
        self.client = TestClient(app)
        for i in range(1, 4):
            response = self.client.post("/cluster/register", json={
                "node_id": f"n{i}", "host_id": f"h{i}", "url": f"http://n{i}:8001",
                "public_url": f"http://localhost:{19000+i}",
                "disks": [{"disk_id": "d1", "total_bytes": 100000, "used_bytes": 0}],
            })
            self.assertEqual(response.status_code, 200)

    def tearDown(self):
        self.client.close()
        self.env.stop()
        database.DB_PATH = self.old_db
        self.tmp.cleanup()

    def allocate(self, path="/docs/a", data=b"abc"):
        cid = uuid.uuid4().hex
        digest = hashlib.sha256(data).hexdigest()
        response = self.client.post("/files/allocate", json={
            "path": path, "size": len(data), "file_hash": digest,
            "chunks": [{"index": 0, "chunk_id": cid, "size": len(data), "hash": digest}],
        })
        self.assertEqual(response.status_code, 200, response.text)
        return response.json(), cid, digest

    def confirm(self, alloc, cid, digest, count=2):
        for rep in alloc["allocations"][cid][:count]:
            r = self.client.post("/files/confirm-chunk", json={"chunk_id": cid, "hash": digest,
                "node_id": rep["node_id"], "disk_id": rep["disk_id"]})
            self.assertEqual(r.status_code, 200, r.text)

    def publish(self, alloc, cid, digest):
        self.confirm(alloc, cid, digest)
        r = self.client.post(f"/files/uploads/{alloc['file_id']}/complete")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def test_quorum_two_publishes_without_third_replica(self):
        alloc, cid, digest = self.allocate()
        result = self.publish(alloc, cid, digest)
        self.assertEqual(result["state"], "SUB_REPLICADO")
        self.assertEqual(self.client.get("/files/metadata", params={"path": "/docs/a"}).status_code, 200)
        self.assertEqual(self.client.post(f"/files/uploads/{alloc['file_id']}/complete").status_code, 200)

    def test_commit_below_quorum_is_rejected(self):
        alloc, cid, digest = self.allocate()
        self.confirm(alloc, cid, digest, 1)
        self.assertEqual(self.client.post(f"/files/uploads/{alloc['file_id']}/complete").status_code, 409)
        self.assertEqual(self.client.get("/files/metadata", params={"path": "/docs/a"}).status_code, 409)

    def test_overwrite_abort_preserves_previous_version(self):
        original = self.allocate()
        self.publish(*original)
        replacement = self.allocate(data=b"new")
        self.confirm(*replacement, count=1)
        before = self.client.get("/files/metadata", params={"path": "/docs/a"}).json()
        self.assertEqual(before["file_id"], original[0]["file_id"])
        self.client.delete(f"/files/uploads/{replacement[0]['file_id']}")
        after = self.client.get("/files/metadata", params={"path": "/docs/a"}).json()
        self.assertEqual(after["file_hash"], original[2])

    def test_overwrite_commit_swaps_version_and_defers_old_blocks(self):
        original = self.allocate()
        self.publish(*original)
        replacement = self.allocate(data=b"new")
        self.publish(*replacement)
        after = self.client.get("/files/metadata", params={"path": "/docs/a"}).json()
        self.assertEqual(after["file_id"], replacement[0]["file_id"])
        with db() as conn:
            garbage = conn.execute("SELECT * FROM chunk_garbage WHERE chunk_id=?", (original[1],)).fetchall()
            self.assertEqual(len(garbage), 2)
            self.assertTrue(all(g["not_before"] > after["updated_at"] for g in garbage))

    def test_expired_write_is_removed_without_controller_restart(self):
        alloc, _, _ = self.allocate()
        with db() as conn:
            conn.execute("UPDATE file_locks SET expires_at='2000-01-01T00:00:00+00:00'")
        with TestClient(app):
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                with db() as conn:
                    exists = conn.execute("SELECT 1 FROM write_sessions WHERE file_id=?", (alloc["file_id"],)).fetchone()
                if not exists:
                    break
                time.sleep(0.05)
            self.assertFalse(exists)
        self.assertEqual(self.client.get("/files/metadata", params={"path": "/docs/a"}).status_code, 404)

    def test_restart_keeps_active_write_and_persisted_quorum(self):
        alloc, cid, digest = self.allocate()
        self.confirm(alloc, cid, digest, 1)
        database.init_db()
        with db() as conn:
            self.assertEqual(conn.execute("SELECT write_quorum FROM write_sessions WHERE file_id=?", (alloc["file_id"],)).fetchone()[0], 2)
        self.confirm(alloc, cid, digest)
        self.assertEqual(self.client.post(f"/files/uploads/{alloc['file_id']}/complete").status_code, 200)

    def test_namespace_changes_conflict_with_upload(self):
        self.allocate()
        self.assertEqual(self.client.delete("/dirs", params={"path": "/docs", "recursive": True}).status_code, 409)
        self.assertEqual(self.client.post("/files/rename", json={"old_path": "/docs", "new_path": "/moved"}).status_code, 409)
        self.assertEqual(self.client.delete("/files", params={"path": "/docs/a"}).status_code, 409)

    def test_confirmation_must_match_allocated_destination(self):
        _, cid, digest = self.allocate()
        r = self.client.post("/files/confirm-chunk", json={"chunk_id": cid, "hash": digest, "node_id": "outsider", "disk_id": "d1"})
        self.assertEqual(r.status_code, 409)

    def test_reservations_and_confirmed_bytes_count_before_heartbeat(self):
        original = self.allocate(data=b"x" * 60000)
        response = self.client.post("/files/allocate", json={
            "path": "/other", "size": 60000, "file_hash": original[2],
            "chunks": [{"index": 0, "chunk_id": uuid.uuid4().hex, "size": 60000, "hash": original[2]}],
        })
        self.assertEqual(response.status_code, 503)
        self.publish(*original)
        replacement, cid, _ = self.allocate(path="/other", data=b"y" * 60000)
        # Dois discos já receberam os 60 KB; apenas o terceiro ainda tem espaço.
        self.assertEqual(len(replacement["allocations"][cid]), 1)
        self.assertEqual(replacement["write_quorum_w"], 1)

    def test_reconciliation_rejects_hash_different_from_metadata(self):
        alloc, cid, _ = self.allocate()
        response = self.client.post("/cluster/register", json={
            "node_id": "n1", "host_id": "h1", "url": "http://n1:8001",
            "disks": [{"disk_id": "d1", "total_bytes": 100000, "used_bytes": 3}],
            "existing_chunks": [cid],
            "existing_replicas": [{"chunk_id": cid, "disk_id": "d1", "hash": "incorrect"}],
        })
        self.assertEqual(response.status_code, 200)
        self.assertIn(cid, response.json()["obsolete_chunks_to_delete"])
        with db() as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM chunk_replicas WHERE chunk_id=? AND node_id='n1'", (cid,)).fetchone())

    def test_restart_releases_stale_pending_repairs(self):
        alloc, cid, digest = self.allocate()
        self.publish(alloc, cid, digest)
        with db() as conn:
            conn.execute("INSERT INTO chunk_replicas (chunk_id,node_id,disk_id,status) VALUES (?,'n3','d1','PENDING')", (cid,))
        database.init_db()
        with db() as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM chunk_replicas WHERE chunk_id=? AND status='PENDING'", (cid,)).fetchone())

    def test_public_addresses_and_direct_browser_routes(self):
        alloc, cid, _ = self.allocate()
        self.assertTrue(all(r["url"].startswith("http://localhost:") for r in alloc["allocations"][cid]))
        self.assertEqual(self.client.get("/dashboard/transfers.js").status_code, 200)
        paths = set(app.openapi()["paths"])
        self.assertNotIn("/dashboard/upload", paths)
        self.assertNotIn("/dashboard/download", paths)

    def test_disk_is_not_recreated_and_reconciliation_checks_hash(self):
        disk_manager.parse_configured_disks(create=True)
        digest = hashlib.sha256(b"abc").hexdigest()
        disk_manager.write_chunk_to_disk("disk1", "test", b"abc", digest)
        self.assertEqual(disk_manager.list_all_existing_chunks(), ["test"])
        (self.root / "disk1/test.chunk").write_bytes(b"corrupt")
        self.assertEqual(disk_manager.list_all_existing_chunks(), [])
        (self.root / "disk1/test.chunk").unlink()
        (self.root / "disk1/test.sha256").unlink()
        (self.root / "disk1").rmdir()
        self.assertEqual(disk_manager.get_disks_status(), [])
        self.assertFalse((self.root / "disk1").exists())

    def test_cli_skips_failed_destination_and_commits_quorum(self):
        source = self.root / "input.bin"
        source.write_bytes(b"abc")
        outer = self
        class Transport:
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def post(self, url, **kw):
                return outer.client.post("/" + url.split("://", 1)[1].split("/", 1)[1], **kw)
            def delete(self, url):
                return outer.client.delete("/" + url.split("://", 1)[1].split("/", 1)[1])
            def put(self, url, content, headers):
                if ":19001/" in url:
                    return httpx.Response(503, request=httpx.Request("PUT", url))
                cid = url.rsplit("/", 1)[1]
                node_id = "n2" if ":19002/" in url else "n3"
                return outer.client.post("/files/confirm-chunk", json={"chunk_id": cid,
                    "hash": headers["X-Expected-Hash"], "node_id": node_id, "disk_id": headers["X-Disk-Id"]})
        with patch("client.cli.httpx.Client", return_value=Transport()):
            result = CliRunner().invoke(cli_app, ["put", str(source), "/cli", "--no-encrypt"])
        self.assertEqual(result.exit_code, 0, result.output + str(result.exception))
        self.assertIn("SUB_REPLICADO", result.output)


if __name__ == "__main__":
    unittest.main(verbosity=2)
