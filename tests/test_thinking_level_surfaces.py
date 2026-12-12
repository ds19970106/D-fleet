"""Surfaces for per-profile thinking levels: CLI, HTTP, web form, and hot reload."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config, thinking_level_options
from herdr_fleet.db import FleetDB
from herdr_fleet.web_server import create_server


class FakeHerdrClient:
    def __init__(self) -> None:
        self._snap = {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def snapshot(self) -> dict:
        return self._snap

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_focus(self, target: str) -> None:
        return None


BASE_CONFIG = """
[fleet]
max_active_agents = 100

[auth_pools.openai-api]
label = "OpenAI API"
max_concurrent = 40
cooldown_sec = 900
priority = 10

[profiles.sol]
label = "Sol"
kind = "codex"
args = ["-m", "gpt-6.2-sol", "-c", "model_reasoning_effort=medium"]
tier = "hard-think"
auth_pool = "openai-api"
weight = 2
description = "primary hard think"

[profiles.deepseek]
label = "DeepSeek"
kind = "pi"
args = ["--model", "deepseek-v4.1-flash"]
tier = "think"
auth_pool = "openai-api"
weight = 1

[profiles.mystery]
label = "Mystery Runner"
kind = "mystery-runner"
args = ["--model", "unknown-1"]
tier = "think"
"""


class SurfaceTestBase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(tmp.cleanup)
        self.tmp_path = Path(tmp.name)
        self.config_path = self.tmp_path / "config.toml"
        self.state_dir = self.tmp_path / "state"
        self.config_path.write_text(BASE_CONFIG, encoding="utf-8")
        self.cfg = load_config(self.config_path, self.state_dir)

    def write_config(self, text: str) -> None:
        self.config_path.write_text(text, encoding="utf-8")
        self.cfg = load_config(self.config_path, self.state_dir)

    def cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["HERDR_FLEET_STATE_DIR"] = str(self.state_dir)
        env["HERDR_SOCKET_PATH"] = str(self.tmp_path / "no-herdr.sock")
        env.pop("HERDR_FLEET_CONFIG", None)
        return subprocess.run(
            [sys.executable, str(ROOT / "bin" / "herdr-fleet"), "--config", str(self.config_path), *args],
            capture_output=True,
            text=True,
            timeout=90,
            env=env,
        )

    def cli_show(self) -> dict:
        proc = self.cli("models", "show", "--json")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def start_server(self) -> int:
        server = create_server(self.cfg, host="127.0.0.1", port=0, herdr=FakeHerdrClient())
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return port

    def request(
        self, method: str, port: int, path: str, payload: dict | None = None
    ) -> tuple[int, dict]:
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return int(resp.status), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read()
            exc.close()
            return int(exc.code), json.loads(body.decode("utf-8")) if body else {}

    def profile(self, payload: dict, name: str) -> dict:
        return next(p for p in payload["profiles"] if p["name"] == name)


class CliThinkingLevelTests(SurfaceTestBase):
    def test_tc07_cli_set_and_clear(self) -> None:
        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "high")
        self.assertEqual(proc.returncode, 0, proc.stderr)

        shown = self.profile(self.cli_show(), "sol")
        self.assertEqual(shown["thinking_level"], "high")
        self.assertEqual(shown["thinking_level_options"], ["low", "medium", "high", "xhigh", "max", "ultra"])
        self.assertEqual(shown["tier"], "hard-think")
        self.assertEqual(shown["weight"], 2)

        proc = self.cli("models", "set-profile", "sol", "--weight", "5")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        shown = self.profile(self.cli_show(), "sol")
        self.assertEqual(shown["thinking_level"], "high")
        self.assertEqual(shown["weight"], 5)

        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        shown = self.profile(self.cli_show(), "sol")
        self.assertEqual(shown["thinking_level"], "")
        self.assertEqual(shown["inherited_thinking_level"], "medium")
        self.assertEqual(shown["weight"], 5)
        self.assertEqual(shown["tier"], "hard-think")
        self.assertEqual(self.profile(self.cli_show(), "deepseek")["thinking_level"], "")

        from_disk = load_config(self.config_path, self.state_dir)
        self.assertEqual(from_disk.profiles["sol"].thinking_level, "")
        self.assertEqual(from_disk.profiles["sol"].weight, 5)


class HttpThinkingLevelTests(SurfaceTestBase):
    def test_tc08_http_and_cli_read_write_contract(self) -> None:
        port = self.start_server()
        status, saved = self.request(
            "POST", port, "/api/models/save", {"profiles": {"sol": {"thinking_level": "xhigh"}}}
        )
        self.assertEqual(status, 200)
        self.assertTrue(saved["ok"])

        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        for key, value in config["fleet_roles"].items():
            self.assertEqual(saved["fleet_roles"][key], value)
        self.assertEqual(
            [p["name"] for p in config["profiles"]], [p["name"] for p in saved["profiles"]]
        )

        from_disk = load_config(self.config_path, self.state_dir)
        for payload in (saved, config, self.cli_show()):
            sol = self.profile(payload, "sol")
            expected = thinking_level_options(from_disk.profiles["sol"])
            self.assertEqual(sol["thinking_level"], "xhigh")
            self.assertEqual(sol["thinking_level_options"], expected)
            self.assertIn("auth_pool", sol)
            self.assertIn("tier", sol)
            self.assertIn("dispatch_count", sol)
        self.assertEqual(self.profile(saved, "sol")["thinking_level"], self.profile(config, "sol")["thinking_level"])

        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        mystery = self.profile(config, "mystery")
        self.assertEqual(mystery["thinking_level"], "")
        self.assertEqual(mystery["thinking_level_options"], [])
        self.assertEqual(self.profile(config, "sol")["tier"], "hard-think")

    def test_tc09_repeated_read_has_no_extra_parse_or_dir_calls(self) -> None:
        lines = ["[fleet]", "max_active_agents = 200", "", "[auth_pools.big]", 'label = "Big"', "max_concurrent = 200", ""]
        for i in range(100):
            k, m = (("codex", "gpt-6.2-sol"), ("pi", "deepseek-v4.1-flash"), ("agy", "gemini-4-neon"))[i % 3]
            lines.extend(
                [
                    f"[profiles.p{i:03d}]",
                    f'label = "P{i:03d}"',
                    f'kind = "{k}"',
                    f"args = {json.dumps(['--model', m] if k != 'codex' else ['-m', m])}",
                    'tier = "think"',
                    'auth_pool = "big"',
                    "weight = 1",
                    "",
                ]
            )
        self.write_config("\n".join(lines))
        port = self.start_server()

        _, expected_payload = self.request("GET", port, "/api/models/config")
        expected_levels = {p["name"]: p["thinking_level_options"] for p in expected_payload["profiles"]}
        timings: list[float] = []
        loads: list[object] = []
        toml_loads: list[object] = []
        dir_calls: list[object] = []

        import tomllib

        real_load = load_config

        def counting_load(*a, **kw):
            loads.append(a)
            return real_load(*a, **kw)

        real_toml = tomllib.load

        def counting_toml(*a, **kw):
            toml_loads.append(a)
            return real_toml(*a, **kw)

        real_iterdir = Path.iterdir

        def counting_iterdir(path_self):
            dir_calls.append(path_self)
            return real_iterdir(path_self)

        with patch("herdr_fleet.config.load_config", counting_load), patch("tomllib.load", counting_toml), patch.object(
            Path, "iterdir", counting_iterdir
        ):
            for _ in range(20):
                started = time.monotonic()
                status, payload = self.request("GET", port, "/api/models/config")
                timings.append((time.monotonic() - started) * 1000.0)
                self.assertEqual(status, 200)
                self.assertEqual(len(payload["profiles"]), 100)
                self.assertTrue(all(p["thinking_level_options"] for p in payload["profiles"]))
                self.assertEqual(
                    {p["name"]: p["thinking_level_options"] for p in payload["profiles"]},
                    expected_levels,
                )

        self.assertEqual(loads, [], "config file must not be reloaded while serializing")
        self.assertEqual(toml_loads, [], "TOML must not be parsed while serializing")
        self.assertEqual(dir_calls, [], "external directory scans must not run while serializing")
        ordered = sorted(timings)
        median = ordered[len(ordered) // 2]
        print(f"TC-09 100 profiles x20: median={median:.2f}ms max={max(timings):.2f}ms")

    def test_tc10_failed_save_is_recoverable_and_keeps_counts(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            for _ in range(3):
                db.record_dispatch("sol", "openai-api")
        port = self.start_server()
        before = self.config_path.read_bytes()

        status, body = self.request(
            "POST",
            port,
            "/api/models/save",
            {
                "profiles": {"sol": {"weight": 9, "thinking_level": "impossible"}},
                "reset_usage": True,
            },
        )
        self.assertEqual(status, 400)
        self.assertIn("Unsupported thinking_level", body["error"])
        self.assertEqual(self.config_path.read_bytes(), before)
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "")
        self.assertEqual(self.profile(config, "sol")["weight"], 2)
        with FleetDB(self.cfg.db_path) as db:
            self.assertEqual(db.get_profile_usage()["sol"]["dispatch_count"], 3)

        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "impossible")
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("Unsupported thinking_level", proc.stderr)
        self.assertEqual(self.config_path.read_bytes(), before)
        with FleetDB(self.cfg.db_path) as db:
            self.assertEqual(db.get_profile_usage()["sol"]["dispatch_count"], 3)

        status, saved = self.request(
            "POST", port, "/api/models/save", {"profiles": {"sol": {"thinking_level": "xhigh"}}}
        )
        self.assertEqual(status, 200)
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "xhigh")


    def _atomic_write(self, text: str) -> None:
        tmp = self.config_path.with_name(self.config_path.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, self.config_path)

    def test_tc13_running_server_sees_external_cli_thinking_level(self) -> None:
        port = self.start_server()
        _, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "")

        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "low")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(self.profile(self.cli_show(), "sol")["thinking_level"], "low")
        self.assertEqual(
            load_config(self.config_path, self.state_dir).profiles["sol"].thinking_level, "low"
        )

        with patch("herdr_fleet.web_server.load_config", wraps=load_config) as loader:
            status, config = self.request("GET", port, "/api/models/config")
            self.assertEqual(status, 200)
            self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")
            self.assertEqual(loader.call_count, 1)
            for _ in range(4):
                status, config = self.request("GET", port, "/api/models/config")
                self.assertEqual(status, 200)
                self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")
            self.assertEqual(loader.call_count, 1, "unchanged config must not be reparsed")

        self.assertEqual(self.cfg.profiles["sol"].thinking_level, "low")
        status, saved = self.request(
            "POST", port, "/api/models/save", {"profiles": {"sol": {"weight": 4}}}
        )
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(saved, "sol")["thinking_level"], "low")
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")
        self.assertEqual(self.profile(config, "sol")["weight"], 4)
        from_disk = load_config(self.config_path, self.state_dir)
        self.assertEqual(from_disk.profiles["sol"].thinking_level, "low")
        self.assertEqual(from_disk.profiles["sol"].weight, 4)

        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "high")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "high")
        self.assertEqual(self.profile(config, "sol")["weight"], 4)

    def test_tc15_transient_read_failure_preserves_signature_and_retries(self) -> None:
        port = self.start_server()
        _, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "")

        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "low")
        self.assertEqual(proc.returncode, 0, proc.stderr)

        with patch("herdr_fleet.web_server.load_config", side_effect=OSError("transient")) as failing:
            status, config = self.request("GET", port, "/api/models/config")
            self.assertEqual(status, 200)
            self.assertEqual(failing.call_count, 1)
            self.assertEqual(self.profile(config, "sol")["thinking_level"], "")

        with patch("herdr_fleet.web_server.load_config", wraps=load_config) as loader:
            status, config = self.request("GET", port, "/api/models/config")
            self.assertEqual(status, 200)
            self.assertEqual(loader.call_count, 1)
            self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")

    def test_tc14_invalid_external_config_keeps_last_good_then_recovers(self) -> None:
        port = self.start_server()
        proc = self.cli("models", "set-profile", "sol", "--thinking-level", "low")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        _, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")
        good_text = self.config_path.read_text(encoding="utf-8")

        self._atomic_write(good_text.replace('thinking_level = "low"', 'thinking_level = "impossible"', 1))
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")

        status, body = self.request(
            "POST", port, "/api/models/save", {"profiles": {"sol": {"weight": 3}}}
        )
        self.assertEqual(status, 400)
        self.assertIn("Unsupported thinking_level", body["error"])
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "low")
        self.assertEqual(self.profile(config, "sol")["weight"], 2)

        self._atomic_write(good_text.replace('thinking_level = "low"', 'thinking_level = "high"', 1))
        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "sol")["thinking_level"], "high")
        self.assertEqual(self.profile(config, "sol")["weight"], 2)

        status, saved = self.request(
            "POST", port, "/api/models/save", {"profiles": {"sol": {"weight": 3}}}
        )
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(saved, "sol")["thinking_level"], "high")
        self.assertEqual(self.profile(saved, "sol")["weight"], 3)


class BrowserHarness:
    """Real headless Chrome via Playwright when the local harness env is provided."""

    @classmethod
    def available(cls) -> bool:
        return bool(
            shutil.which("node")
            and os.environ.get("HERDR_T053_CHROME_BIN")
            and os.environ.get("HERDR_T053_PLAYWRIGHT_PATH")
        )

    @classmethod
    def run(cls, script: str, *, timeout: int = 120) -> dict:
        env = dict(os.environ)
        env["NODE_PATH"] = env["HERDR_T053_PLAYWRIGHT_PATH"]
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
        )
        if proc.returncode != 0:
            raise AssertionError(f"browser harness failed:\n{proc.stdout}\n{proc.stderr}")
        return json.loads(proc.stdout.strip().splitlines()[-1])


def _browser_prelude() -> str:
    return """
const { chromium } = require('playwright');
(async () => {
  const browser = await chromium.launch({ executablePath: process.env.HERDR_T053_CHROME_BIN, headless: true });
  const page = await browser.newPage();
  const errors = [];
  page.on('pageerror', e => errors.push(String(e)));
  async function shot(name) {
    if (process.env.HERDR_T053_EVIDENCE) {
      await page.screenshot({ path: require('path').join(process.env.HERDR_T053_EVIDENCE, name + '.png'), fullPage: true });
    }
  }
  async function openModal() {
    await page.evaluate(() => openModelConfigModal());
    await page.waitForSelector('[data-mc-prof-card]');
    await page.waitForSelector('select[data-mc-field="thinking_level"]');
  }
  async function save() {
    await page.click('#modelConfigSaveBtn');
    await page.waitForFunction(() => !document.getElementById('modelConfigModal').classList.contains('open'));
  }
"""


def _browser_epilogue() -> str:
    return """
  await browser.close();
  console.log(JSON.stringify({ errors, result }));
})().catch(e => { console.error(e.stack || String(e)); process.exit(1); });
"""


class BrowserSurfaceTests(SurfaceTestBase):
    def setUp(self) -> None:
        super().setUp()
        if not BrowserHarness.available():
            self.skipTest("set HERDR_T053_CHROME_BIN and HERDR_T053_PLAYWRIGHT_PATH for the browser acceptance harness")

    def test_tc11_modal_save_and_reopen(self) -> None:
        self.write_config(
            BASE_CONFIG
            + """
[profiles.override]
label = "Override"
kind = "pi"
args = ["--model", "deepseek-v4.1-flash"]
tier = "exec"
auth_pool = "openai-api"
weight = 1
thinking_level = "high"
"""
        )
        port = self.start_server()
        script = (
            _browser_prelude()
            + """
  await page.goto(BASE_URL, { waitUntil: 'domcontentloaded' });
  async function snapshot() {
    return page.evaluate(() => {
      const out = {};
      for (const card of document.querySelectorAll('[data-mc-prof-card]')) {
        const sel = card.querySelector('select[data-mc-field="thinking_level"]');
        if (!sel) continue;
        const label = card.querySelector(`label[for="${sel.id}"]`);
        out[card.dataset.mcProfCard] = {
          value: sel.value,
          text: sel.options[sel.selectedIndex]?.textContent || '',
          label: label ? label.textContent : '',
          labelFor: label ? label.getAttribute('for') : '',
          selectId: sel.id,
        };
      }
      return out;
    });
  }
  await openModal();
  const first = await snapshot();
  await page.locator('[data-mc-prof-card="sol"] select[data-mc-field="thinking_level"]').scrollIntoViewIfNeeded();
  await shot('tc11-modal-initial');
  await page.fill('[data-mc-prof="sol"][data-mc-field="weight"]', '4');
  await save();
  const afterFirstSaveToml = require('fs').readFileSync(CONFIG_PATH, 'utf8');
  await openModal();
  const afterWeight = await snapshot();
  await page.locator('[data-mc-prof-card="sol"]').getByLabel('思考等级 (thinking_level)').selectOption('ultra');
  await shot('tc11-selected-ultra');
  await save();
  await openModal();
  const afterLevel = await snapshot();
  await page.locator('[data-mc-prof-card="sol"]').getByLabel('思考等级 (thinking_level)').selectOption('');
  await save();
  await openModal();
  const afterInherit = await snapshot();
  result = { first, afterWeight, afterLevel, afterInherit, afterFirstSaveToml };
"""
            + _browser_epilogue()
        ).replace("BASE_URL", json.dumps(f"http://127.0.0.1:{port}/")).replace(
            "CONFIG_PATH", json.dumps(str(self.config_path))
        )
        data = BrowserHarness.run(script)["result"]

        self.assertEqual(data["first"]["sol"]["value"], "")
        self.assertIn("沿用既有启动参数或客户端默认", data["first"]["sol"]["text"])
        self.assertIn("medium", data["first"]["sol"]["text"])
        self.assertTrue(data["first"]["sol"]["labelFor"])
        self.assertEqual(data["first"]["sol"]["labelFor"], data["first"]["sol"]["selectId"])
        self.assertEqual(data["first"]["override"]["value"], "high")
        self.assertEqual(data["afterWeight"]["sol"]["value"], "")
        self.assertEqual(data["afterWeight"]["override"]["value"], "high")
        self.assertEqual(data["afterLevel"]["sol"]["value"], "ultra")
        self.assertEqual(data["afterInherit"]["sol"]["value"], "")

        first_save = tomllib.loads(data["afterFirstSaveToml"])
        self.assertNotIn("thinking_level", first_save["profiles"]["sol"])
        self.assertEqual(first_save["profiles"]["sol"]["weight"], 4)
        self.assertEqual(first_save["profiles"]["override"]["thinking_level"], "high")

        config = load_config(self.config_path, self.state_dir)
        self.assertEqual(config.profiles["sol"].weight, 4)
        self.assertEqual(config.profiles["sol"].thinking_level, "")
        self.assertEqual(config.profiles["override"].thinking_level, "high")
        self.assertEqual(config.profiles["sol"].tier, "hard-think")

    def test_tc12_labels_escaping_and_secret_boundary(self) -> None:
        sentinel = "sentinel-T053-credential-9f2a"
        self.write_config(
            BASE_CONFIG.replace('label = "https://example.invalid"', 'label = "Safe"')
            + f"""
[profiles.special]
label = 'Think "quoted" <y> & co'
kind = "codex"
args = ["-m", "gpt-6.2-sol"]
tier = "think"
auth_pool = "openai-api"
weight = 1

[profiles.special.env]
T053_SENTINEL = "{sentinel}"

"""
        )
        port = self.start_server()
        script = (
            _browser_prelude()
            + """
  await page.goto(BASE_URL, { waitUntil: 'domcontentloaded' });
  await openModal();
  await page.locator('[data-mc-prof-card="special"]').scrollIntoViewIfNeeded();
  await shot('tc12-labels-and-unknown-runner');
  result = await page.evaluate(() => {
    const card = document.querySelector('[data-mc-prof-card="special"]');
    const sel = card.querySelector('select[data-mc-field="thinking_level"]');
    const label = sel ? card.querySelector(`label[for="${sel.id}"]`) : null;
    const unknownCard = document.querySelector('[data-mc-prof-card="mystery"]');
    return {
      specialLabelText: card.textContent,
      specialSelectCount: card.querySelectorAll('select[data-mc-field="thinking_level"]').length,
      selectedLabel: label ? label.textContent : '',
      injectedNodeCount: card.querySelectorAll('y').length,
      unknownSelectCount: unknownCard ? unknownCard.querySelectorAll('select[data-mc-field="thinking_level"]').length : -1,
      options: sel ? Array.from(sel.options).map(o => o.textContent) : [],
      pageText: document.body.textContent,
      html: document.documentElement.outerHTML,
    };
  });
"""
            + _browser_epilogue()
        ).replace("BASE_URL", json.dumps(f"http://127.0.0.1:{port}/"))
        data = BrowserHarness.run(script)["result"]

        self.assertEqual(data["specialSelectCount"], 1)
        self.assertEqual(data["unknownSelectCount"], 0)
        self.assertIn('Think "quoted" <y> & co', data["specialLabelText"])
        self.assertEqual(data["injectedNodeCount"], 0)
        self.assertEqual(data["selectedLabel"], "思考等级 (thinking_level)")
        self.assertTrue(data["options"][0].startswith("继承 — 沿用既有启动参数或客户端默认"))

        status, config = self.request("GET", port, "/api/models/config")
        self.assertEqual(status, 200)
        self.assertEqual(self.profile(config, "mystery")["thinking_level_options"], [])
        cli_json = json.dumps(self.cli_show(), ensure_ascii=False)
        http_json = json.dumps(config, ensure_ascii=False)
        self.assertNotIn(sentinel, data["pageText"])
        self.assertNotIn(sentinel, data["html"])
        self.assertNotIn(sentinel, cli_json)
        self.assertNotIn(sentinel, http_json)


if __name__ == "__main__":
    unittest.main()
