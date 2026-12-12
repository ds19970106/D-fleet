import json
import os
import socket
import tempfile
import tomllib
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from herdr_fleet.config import inherited_thinking_level, load_config, thinking_level_options, update_models_config
from herdr_fleet.orchestrator import _build_effective_agent_args


class ThinkingLevelTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.dict(os.environ, {"HOME": str(self.root)}))
        self.path = self.root / "fleet.toml"
        self.state = self.root / "state"
        self.codex = self.root / "codex"
        self.codex.mkdir()
        (self.codex / "config.toml").write_text('model_verbosity = "low"\n')

    def load_profiles(self, entries):
        lines = ["[fleet]", "max_active_agents = 100"]
        for name, kind, args in entries:
            lines.extend([
                f"[profiles.{name}]", f'kind = "{kind}"', f"args = {json.dumps(args)}",
                f"[profiles.{name}.env]", f"CODEX_HOME = {json.dumps(str(self.codex))}",
            ])
        self.path.write_text("\n".join(lines) + "\n")
        self.reload()

    def reload(self):
        self.cfg = load_config(self.path, self.state)

    def build(self, name):
        return _build_effective_agent_args(self.cfg, self.cfg.profiles[name], name, self.root)

    def set_level(self, name, level):
        update_models_config(self.cfg, profiles={name: {"thinking_level": level}})

    def test_tc01_legacy_roundtrip(self):
        self.load_profiles([("sol", "codex", ["-m", "gpt-6.2-sol", "-c", "model_reasoning_effort=medium"])])
        before = self.build("sol")
        update_models_config(self.cfg, profiles={"sol": {"weight": 2}})
        self.assertNotIn("thinking_level", tomllib.loads(self.path.read_text())["profiles"]["sol"])
        self.assertEqual(self.build("sol"), before)
        for level in ("ultra", ""):
            self.set_level("sol", level)
            self.assertEqual(self.cfg.profiles["sol"].thinking_level, level)
            self.reload()
            self.assertEqual(self.cfg.profiles["sol"].thinking_level, level)
            if level:
                self.assertIn("model_reasoning_effort=ultra", self.build("sol"))
            else:
                self.assertEqual(self.build("sol"), before)
        self.assertEqual(inherited_thinking_level(self.cfg.profiles["sol"]), "medium")

    def test_tc02_replace_codex_and_pi_options(self):
        for kind, model, old, new in (
            ("codex", "gpt-6.2-sol",
             ["-c", 'model_reasoning_effort="low"', "--config=model_reasoning_effort=high",
              "--config", "model_reasoning_effort=xhigh", "-c=model_reasoning_effort=max"],
             ["-c", "model_reasoning_effort=medium"]),
            ("pi", "lumina/gpt-6.2-sol", ["--thinking", "low", "--thinking=high"], ["--thinking", "medium"]),
        ):
            for existing in (old, []):
                with self.subTest(kind=kind, existing=existing):
                    extra = ["--disable", "apps", "--config", "model_verbosity=low"] if kind == "codex" else ["--no-tools"]
                    original = ["--model", model, *existing[:2], *extra, *existing[2:]]
                    self.load_profiles([("sol", kind, original)])
                    env = dict(self.cfg.profiles["sol"].env)
                    self.set_level("sol", "medium")
                    expected = ["--model", model, *extra, *new]
                    if kind == "codex":
                        expected.extend(["--disable", "plugins"])
                    for _ in range(2):
                        self.assertEqual(self.build("sol"), expected)
                    self.assertEqual(self.cfg.profiles["sol"].args, original)
                    self.assertEqual(self.cfg.profiles["sol"].env, env)
        trusted = tomllib.loads((self.codex / "config.toml").read_text())
        self.assertEqual(trusted["model_verbosity"], "low")
        self.assertEqual(trusted["projects"][str(self.root.resolve())]["trust_level"], "trusted")

    def test_tc03_gemini_catalog_and_session_suffix(self):
        settings = '{"trustedWorkspaces":["/example"]}'
        self.load_profiles([
            ("neon", "agy", ["--model=gemini-4-neon-high", "--effort", "high", "--effort=xhigh", "--settings", settings]),
            ("carbon", "agy", ["--model", "gemini-4-carbon-medium", "--effort=medium", "--effort", "low", "--settings=" + settings]),
            ("auto", "agy", ["--model", "gemini-4-neon-medium"]),
        ])
        self.set_level("neon", "low")
        self.set_level("carbon", "high")
        self.assertEqual(self.build("neon"), ["--model=gemini-4-neon-low", "--settings", settings, "--effort", "low"])
        self.assertEqual(self.build("carbon"), ["--model", "gemini-4-carbon-high", "--settings=" + settings, "--effort", "high"])
        self.assertEqual(inherited_thinking_level(self.cfg.profiles["neon"]), "")
        self.assertEqual(inherited_thinking_level(self.cfg.profiles["auto"]), "medium")
        with self.assertRaisesRegex(ValueError, "thinking_level"):
            self.set_level("carbon", "xhigh")
        self.set_level("auto", "xhigh")
        args = self.build("auto")
        self.assertEqual(args[:-1], ["--model", "gemini-4-neon-xhigh", "--effort", "xhigh", "--settings"])
        self.assertEqual(json.loads(Path(args[-1]).read_text())["trustedWorkspaces"], [str(self.root)])

    def test_tc04_atomic_rejection_and_retry(self):
        self.load_profiles([("first", "codex", []), ("second", "agy", ["--model", "gemini-4-carbon-medium"])])
        original_bytes = self.path.read_bytes()
        original_profiles = deepcopy(self.cfg.profiles)
        for invalid in (None, False, 3, [], {}, "xhigh", "bogus", " "):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "thinking_level"):
                    update_models_config(self.cfg, profiles={"first": {"weight": 7}, "second": {"thinking_level": invalid}})
                self.assertEqual(self.path.read_bytes(), original_bytes)
                self.assertEqual(self.cfg.profiles, original_profiles)
        update_models_config(self.cfg, profiles={"first": {"weight": 7}, "second": {"thinking_level": "high"}})
        self.reload()
        self.assertEqual(self.cfg.profiles["first"].weight, 7)
        self.assertEqual(self.cfg.profiles["second"].thinking_level, "high")
        # Validate against the model in the candidate TOML, including args-only edits.
        update_models_config(self.cfg, profiles={"second": {"args": ["--model=gemini-4-neon-high"], "thinking_level": "xhigh"}})
        before = self.path.read_bytes()
        with self.assertRaisesRegex(ValueError, "thinking_level"):
            update_models_config(self.cfg, profiles={"second": {"args": ["--model=gemini-4-carbon-medium"]}})
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(self.cfg.profiles["second"].args, ["--model=gemini-4-neon-high"])

    def test_tc05_model_boundaries(self):
        gpt = ["low", "medium", "high", "xhigh", "max", "ultra"]
        cases = [
            ("astra", "codex", "gpt-6.2-astra", gpt), ("sol", "codex", "gpt-6.2-sol", gpt),
            ("pi", "pi", "lumina/gpt-6.2-sol", ["low", "medium", "high"]),
            ("deepseek", "codex", "deepseek-v4.1-flash", ["low", "medium", "high", "max"]),
            ("neon", "agy", "gemini-4-neon-high", ["low", "medium", "high", "xhigh"]),
            ("carbon", "agy", "gemini-4-carbon-medium", ["low", "medium", "high"]),
            ("unknown", "custom", "gpt-6.2-sol", []),
        ]
        self.load_profiles([(name, kind, ["--model", model]) for name, kind, model, _ in cases])
        for name, _, _, expected in cases:
            self.assertEqual(thinking_level_options(self.cfg.profiles[name]), expected)
        with self.assertRaisesRegex(ValueError, "thinking_level"):
            self.set_level("unknown", "high")
        self.assertEqual(self.build("unknown"), ["--model", "gpt-6.2-sol"])
        for value in ("false", '"xhigh"'):
            self.path.write_text(f'[profiles.manual]\nkind = "agy"\nargs = ["--model=gemini-4-carbon-low"]\nthinking_level = {value}\n')
            with self.assertRaisesRegex(ValueError, "thinking_level"):
                self.reload()

    def test_pi_openrouter_deepseek_uses_only_levels_retained_by_pi(self):
        model = "deepseek/deepseek-v4.1-flash"
        cases = [
            (["--provider", "openrouter", "--model", model, "--thinking", "medium"],
             ["--provider", "openrouter", "--model", model]),
            (["--provider=openrouter", f"--model={model}:medium"],
             ["--provider", "openrouter", "--model", model]),
            ([f"--model=openrouter/{model}", "--thinking=medium"],
             ["--model", f"openrouter/{model}"]),
            (["--model", "openrouter/deepseek-v4.1-flash:medium"],
             ["--model", "openrouter/deepseek-v4.1-flash"]),
            (["--provider", "openrouter", "--model", "deepseek-v4.1-flash:medium"],
             ["--provider", "openrouter", "--model", "deepseek-v4.1-flash"]),
            (["--provider", "openrouter", "--model", f"openrouter/{model}:batch:medium"],
             ["--provider", "openrouter", "--model", f"openrouter/{model}:batch"]),
        ]
        for args, overrides in cases:
            with self.subTest(args=args):
                self.load_profiles([("flash", "pi", args)])
                profile = self.cfg.profiles["flash"]
                self.assertEqual(thinking_level_options(profile), ["off", "low", "high", "max"])
                self.assertEqual(inherited_thinking_level(profile), "medium")
                self.assertEqual(self.build("flash"), args)

                self.set_level("flash", "high")
                self.reload()
                self.assertEqual(self.build("flash"), [*overrides, "--thinking", "high"])
                before = self.path.read_bytes()
                for unsupported in ("minimal", "medium", "xhigh"):
                    with self.assertRaisesRegex(ValueError, "thinking_level"):
                        self.set_level("flash", unsupported)
                    self.assertEqual(self.path.read_bytes(), before)
                self.assertEqual(self.cfg.profiles["flash"].thinking_level, "high")

                self.set_level("flash", "")
                self.reload()
                self.assertEqual(self.build("flash"), args)
                self.path.write_text(before.decode().replace('thinking_level = "high"', 'thinking_level = "medium"'))
                with self.assertRaisesRegex(ValueError, "thinking_level"):
                    self.reload()

    def test_pi_openrouter_deepseek_requires_the_matching_provider_and_model(self):
        model = "deepseek/deepseek-v4.1-flash"
        cases = [
            ("codex", ["--provider", "openrouter", "-m", model], ["low", "medium", "high", "max"]),
            ("pi", ["--model", model], ["low", "medium", "high", "max"]),
            ("pi", ["--provider", "vercel-ai-gateway", "--model", model], ["low", "medium", "high", "max"]),
            ("pi", ["--provider", "openrouter", "--model", "other/deepseek-v4.1-flash"], ["low", "medium", "high", "max"]),
            ("pi", ["--provider", "lumina", "--model", f"openrouter/{model}"], ["low", "medium", "high", "max"]),
            ("pi", ["--provider", "openrouter", "--model", "deepseek/deepseek-v4-flash"],
             ["off", "minimal", "low", "medium", "high", "xhigh", "max"]),
        ]
        self.load_profiles([(f"p{i}", kind, args) for i, (kind, args, _) in enumerate(cases)])
        for i, (kind, args, levels) in enumerate(cases):
            with self.subTest(kind=kind, args=args):
                self.assertEqual(thinking_level_options(self.cfg.profiles[f"p{i}"]), levels)

    def test_tc06_1000_loaded_profile_launches(self):
        fixtures = [
            ("codex", ["-m", "gpt-6.2-astra"], "ultra"),
            ("pi", ["--model", "lumina/gpt-6.2-sol"], "medium"),
            ("agy", ["--model=gemini-4-neon-low", "--settings", "{}"], "xhigh"),
            ("agy", ["--model=gemini-4-carbon-medium", "--settings", "{}"], "low"),
        ]
        entries = [fixtures[i % len(fixtures)] for i in range(100)]
        self.load_profiles([(f"p{i}", kind, args) for i, (kind, args, _) in enumerate(entries)])
        self.assertEqual(self.cfg.max_active_agents, len(entries))
        update_models_config(self.cfg, profiles={f"p{i}": {"thinking_level": level} for i, (_, _, level) in enumerate(entries)})
        with (
            patch("tomllib.load", wraps=tomllib.load) as loads_file,
            patch("tomllib.loads", wraps=tomllib.loads) as loads_text,
            patch.object(socket.socket, "connect", side_effect=AssertionError) as connect,
            patch("subprocess.Popen", side_effect=AssertionError) as process,
        ):
            for _ in range(10):
                for i, (kind, _, level) in enumerate(entries):
                    name = f"p{i}"
                    self.assertIn(level, thinking_level_options(self.cfg.profiles[name]))
                    args = self.build(name)
                    flag = {"codex": "-c", "pi": "--thinking", "agy": "--effort"}[kind]
                    value = args[args.index(flag) + 1]
                    self.assertEqual(value, f"model_reasoning_effort={level}" if kind == "codex" else level)
            for counter in (loads_file, loads_text, connect, process):
                counter.assert_not_called()
