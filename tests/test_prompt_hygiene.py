"""Mechanical prompt/context hygiene, scoping, and Codex isolation invariants for herdr-fleet."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from herdr_fleet.config import load_config
from herdr_fleet.contexts import (
    VALID_INJECT_TARGETS,
    audit_contexts,
    build_planner_context_bundle,
    build_reviewer_context_bundle,
    build_worker_context_bundle,
    list_contexts,
    optimize_contexts,
    save_context,
)
from herdr_fleet.token_monitor import (
    collect_task_token_report,
    dismiss_token_alert,
    dismiss_token_alerts_batch,
)
from herdr_fleet.db import FleetDB
from herdr_fleet.orchestrator import (
    MAX_REPORT_SUMMARY_CHARS,
    MAX_SUBTASK_PROMPT_CHARS,
    MAX_TEST_CASE_FIELD_CHARS,
    MAX_TEST_EVIDENCE_CHARS,
    SOFT_SUBTASK_PROMPT_WARN_CHARS,
    _build_effective_agent_args,
    apply_plan,
    detect_parallel_write_scope_overlaps,
    publish_qa_design,
    report_subtask,
    submit_test_plan,
)
from herdr_fleet.prompts import (
    _format_profiles_desc,
    build_merge_push_prompt,
    build_planner_prompt,
    build_qa_design_prompt,
    build_test_review_prompt,
    build_worker_prompt,
)


class _FakeHerdrClient:
    def snapshot(self) -> dict:
        return {"agents": [], "panes": [], "workspaces": [], "tabs": []}

    def pane_read(self, pane_id: str, *, lines: int = 30) -> str:
        return ""

    def agent_close(self, target: str) -> None:
        return None


class PromptHygieneTests(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(self._td.name)
        self.cfg = load_config(
            config_path=self.tmp / "config.toml",
            state_dir=self.tmp / "state",
        )
        # Simulate disabled OpenAI/Codex pools
        self.cfg.auth_pools["codex-account"].max_concurrent = 0
        self.cfg.auth_pools["openai-api"].max_concurrent = 0
        # Register a standalone non-scoped repo (herdr-fleet)
        self.cfg.repos["herdr-fleet"] = self.cfg.repos["core-app"].__class__(
            name="herdr-fleet",
            path=self.tmp / "herdr-fleet",
            default_base="main",
            build_hint="python3 -m unittest",
        )

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_valid_inject_targets_and_qa_isolation(self) -> None:
        self.assertIn("qa", VALID_INJECT_TARGETS)
        self.assertIn("all", VALID_INJECT_TARGETS)
        docs = {d.id: d for d in list_contexts(self.cfg.contexts_dir)}
        self.assertEqual(docs["qa-test-framework"].inject_to, "qa")
        self.assertIn("backend-svc", docs["project-architecture"].repos)

        # Non-HMH single-repo planner must NOT get project-architecture, qa-test-framework, or frontend-client
        p_bundle = build_planner_context_bundle(
            self.cfg.contexts_dir,
            task_repo="herdr-fleet",
            title="修复 web ui 看板和 api server cli",
            description="更新 herdr_fleet/web_server.py 和 cli.py",
        )
        p_ids = [c["id"] for c in p_bundle["injected"]]
        self.assertEqual(p_ids, ["global-principles"])

        # Non-HMH worker must ONLY get global-principles
        w_bundle = build_worker_context_bundle(
            self.cfg.contexts_dir,
            repo="herdr-fleet",
            write_scope=["herdr_fleet/db.py"],
            title="数据层改造",
            prompt_text="修改 db.py",
        )
        self.assertEqual([c["id"] for c in w_bundle["injected"]], ["global-principles"])

        # Non-HMH reviewer gets global-principles + qa-test-framework only (NO project-architecture)
        r_bundle = build_reviewer_context_bundle(
            self.cfg.contexts_dir,
            repo="herdr-fleet",
            write_scope=["herdr_fleet/db.py"],
            title="数据层改造",
            description="修改 db.py",
        )
        self.assertEqual([c["id"] for c in r_bundle["injected"]], ["global-principles", "qa-test-framework"])

    def test_disabled_profiles_omitted_from_prompt_and_rejected_by_apply_plan(self) -> None:
        desc = _format_profiles_desc(self.cfg)
        for dead in ("think-pro", "think-lite", "think-pro-api", "think-lite-api"):
            self.assertNotIn(dead, desc)
        self.assertIn("architect", desc)
        self.assertIn("fast-exec", desc)

        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("Test disabled profile reject", "herdr-fleet")
            with self.assertRaisesRegex(ValueError, "disabled profile"):
                apply_plan(
                    self.cfg,
                    db,
                    t["id"],
                    {
                        "subtasks": [
                            {
                                "id": "s1",
                                "title": "Bad profile",
                                "repo": "herdr-fleet",
                                "write_scope": ["a.py"],
                                "profile": "think-pro",
                            }
                        ]
                    },
                )

    def test_parallel_write_scope_overlap_detection(self) -> None:
        subs = [
            {"id": "T1-s1", "repo": "herdr-fleet", "depends_on": [], "write_scope": ["herdr_fleet/db.py"]},
            {"id": "T1-s2", "repo": "herdr-fleet", "depends_on": [], "write_scope": ["herdr_fleet/db.py"]},
            {"id": "T1-s3", "repo": "herdr-fleet", "depends_on": ["T1-s1", "T1-s2"], "write_scope": ["herdr_fleet/db.py"]},
        ]
        overlaps = detect_parallel_write_scope_overlaps(subs)
        self.assertEqual(len(overlaps), 1)
        self.assertEqual(overlaps[0][:3], ("T1-s1", "T1-s2", "herdr-fleet"))

    def test_brief_size_budgets_for_single_repo_non_hmh_task(self) -> None:
        task = {
            "id": "T901",
            "title": "修复用例收敛校验",
            "repo": "herdr-fleet",
            "description": "在 herdr_fleet/db.py 增加 replaces 收敛和 watch_notified 字段。",
            "attachments": [],
        }
        sub = {
            "id": "T901-s1",
            "title": "数据层改造",
            "repo": "herdr-fleet",
            "write_scope": ["herdr_fleet/db.py"],
            "depends_on": [],
            "modules": [],
            "scope_summary": "只改 db.py",
            "prompt": "实现 normalize_test_cases 与 validate_test_cases_for_done。",
            "verify_cmd": "python3 -m py_compile herdr_fleet/db.py",
            "test_cases": [{"id": "TC-01", "title": "收敛校验", "scenario": "s", "expected": "e", "kind": "unit", "fidelity": "L1", "dimension": "happy", "mocks": []}],
        }
        p_ctx = build_planner_context_bundle(self.cfg.contexts_dir, task_repo="herdr-fleet", title=task["title"], description=task["description"])
        planner_b = build_planner_prompt(task, self.cfg, context_block=p_ctx["markdown"])
        self.assertLessEqual(len(planner_b), 4500, f"Single-repo planner brief bloated: {len(planner_b)} chars")
        self.assertNotIn("pstack-workflow", planner_b)
        self.assertNotIn("ANGE-BIGBANG", planner_b)

        w_ctx = build_worker_context_bundle(self.cfg.contexts_dir, repo="herdr-fleet", write_scope=sub["write_scope"], title=sub["title"], prompt_text=sub["prompt"])
        worker_b = build_worker_prompt(task, sub, self.cfg.repos["herdr-fleet"], self.tmp / "rep.md", context_block=w_ctx["markdown"])
        self.assertLessEqual(len(worker_b), 3500, f"Single-repo worker brief bloated: {len(worker_b)} chars")

        r_ctx = build_reviewer_context_bundle(self.cfg.contexts_dir, repo="herdr-fleet", write_scope=sub["write_scope"], title=sub["title"], description=task["description"])
        review_b = build_test_review_prompt(task, sub, context_block=r_ctx["markdown"], all_subtasks=[sub])
        self.assertLessEqual(len(review_b), 4500, f"Test review brief bloated: {len(review_b)} chars")

        mp_b = build_merge_push_prompt(task, sub, self.cfg.repos["herdr-fleet"], source_branch="fleet/t901-integration", target_branch="main")
        self.assertIn("--force", mp_b)

    def test_codex_effective_args_strip_plugins_and_apps(self) -> None:
        prof = self.cfg.profiles["fast-exec"]
        prof.env = {"CODEX_HOME": str(self.tmp / "fake_codex_home")}
        args = _build_effective_agent_args(self.cfg, prof, "t901-s1-ds", self.tmp)
        self.assertIn("--disable", args)
        pairs = [(args[i], args[i + 1]) for i in range(len(args) - 1)]
        self.assertIn(("--disable", "plugins"), pairs)
        self.assertIn(("--disable", "apps"), pairs)

    def test_context_audit_and_deterministic_optimize(self) -> None:
        # Clean starter contexts must pass audit with 100/100
        clean = audit_contexts(self.cfg.contexts_dir)
        self.assertTrue(clean["ok"], f"Starter contexts should pass audit cleanly: {clean['issues']}")
        self.assertEqual(clean["score"], 100)

        # Introduce scope leak, generic keywords, and duplicate bullets
        dup_rule = "- **严格遵守范围边界与最小改动**：严守 `write_scope`，只做需求以内的事，不顺手重构无关逻辑，不提交临时脚本/日志；需越界时直接报 `blocked`（一句写清文件与原因）。"
        save_context(
            self.cfg.contexts_dir,
            {
                "id": "qa-test-framework",
                "title": "QA",
                "layer": "global",
                "inject_to": "both",
                "priority": 15,
                "content": f"{dup_rule}\n\n\n{dup_rule}\n- 保留独立规则用于 QA 检查与验证。",
            },
        )
        save_context(
            self.cfg.contexts_dir,
            {
                "id": "backend-runtime",
                "title": "Backend",
                "layer": "module",
                "repos": ["backend-svc"],
                "keywords": ["sandbox", "api", "cli"],
                "inject_to": "both",
                "priority": 20,
                "content": f"{dup_rule}\n- 严禁持业务锁跨网探活。",
            },
        )
        dirty = audit_contexts(self.cfg.contexts_dir)
        self.assertFalse(dirty["ok"])
        codes = {i["code"] for i in dirty["issues"]}
        self.assertIn("qa_scope_leak", codes)
        self.assertIn("generic_keywords", codes)
        self.assertIn("duplicate_rules", codes)

        # Run deterministic optimize with backup
        opt = optimize_contexts(self.cfg.contexts_dir, apply=True, backup_dir=self.tmp / "backups")
        self.assertTrue(opt["applied"])
        self.assertGreaterEqual(opt["changed_count"], 2)
        self.assertGreater(opt["saved_chars"], 0)
        self.assertTrue(opt["after_audit"]["ok"], f"Post-optimize issues remain: {opt['after_audit']['issues']}")

    def test_token_monitor_parses_codex_and_agy_and_triggers_and_dismisses_alerts(self) -> None:
        import json as _json

        codex_sess_dir = self.tmp / "codex_sessions"
        codex_sess_dir.mkdir(parents=True)
        agy_brain_dir = self.tmp / "agy_brain"
        (agy_brain_dir / "conv-1" / ".system_generated" / "logs").mkdir(parents=True)
        self.cfg.briefs_dir.mkdir(parents=True, exist_ok=True)
        (self.cfg.briefs_dir / "T888-s1.md").write_text("x" * 17000, encoding="utf-8")

        # Synthetic Codex rollout for T888-s1 with 2 chunked brief reads and high context overhead (>50%)
        codex_lines = [
            {"type": "session_meta", "payload": {"cwd": "/tmp/worktrees/fleet/T888/s1", "model_provider": "fast-api"}},
            {"type": "response_item", "payload": {"type": "function_call", "arguments": '{"cmd":"cat briefs/T888-s1.md"}'}},
            {"type": "event_msg", "payload": {"type": "token_count", "info": {"last_token_usage": {"input_tokens": 16000, "cached_input_tokens": 15000, "output_tokens": 50}, "total_token_usage": {"input_tokens": 16000, "cached_input_tokens": 15000, "output_tokens": 50}}}},
            {"type": "response_item", "payload": {"type": "function_call", "arguments": '{"cmd":"sed -n 1,100p briefs/T888-s1.md"}'}},
            {"type": "event_msg", "payload": {"type": "token_count", "info": {"last_token_usage": {"input_tokens": 24000, "cached_input_tokens": 16000, "output_tokens": 60}, "total_token_usage": {"input_tokens": 40000, "cached_input_tokens": 31000, "output_tokens": 110}}}},
            {"type": "response_item", "payload": {"type": "function_call", "arguments": '{"cmd":"pytest"}'}},
            {"type": "event_msg", "payload": {"type": "token_count", "info": {"last_token_usage": {"input_tokens": 30000, "cached_input_tokens": 24000, "output_tokens": 100}, "total_token_usage": {"input_tokens": 70000, "cached_input_tokens": 55000, "output_tokens": 210}}}},
        ]
        (codex_sess_dir / "rollout-t888.jsonl").write_text(
            "\n".join(_json.dumps(x) for x in codex_lines) + "\n", encoding="utf-8"
        )

        # Synthetic AGY transcript for T888-s1-tr1
        agy_lines = [
            {"type": "USER_INPUT", "content": "读取 briefs/T888-s1-tr1.md"},
            {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon-medium", "input_tokens": 13000, "cache_read_tokens": 0, "output_tokens": 100, "thinking_tokens": 50},
            {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon-medium", "input_tokens": 15000, "cache_read_tokens": 13000, "output_tokens": 200, "thinking_tokens": 100},
            {"type": "PLANNER_RESPONSE", "model": "gemini-4-carbon-medium", "input_tokens": 2000, "cache_read_tokens": 28000, "output_tokens": 150, "thinking_tokens": 50},
        ]
        (agy_brain_dir / "conv-1" / ".system_generated" / "logs" / "transcript.jsonl").write_text(
            "\n".join(_json.dumps(x) for x in agy_lines) + "\n", encoding="utf-8"
        )

        tasks = [{"id": "T888", "title": "Token test task", "status": "done", "repo": "herdr-fleet"}]
        rep = collect_task_token_report(
            self.cfg,
            tasks=tasks,
            codex_session_roots=[codex_sess_dir],
            agy_brain_dir=agy_brain_dir,
            force_refresh=True,
        )
        t888 = rep["by_task"]["T888"]
        self.assertEqual(t888["agent_count"], 2)
        self.assertEqual(t888["input_tokens"], 70000 + 71000)
        self.assertGreater(t888["context_overhead_pct"], 55.0)
        self.assertEqual(t888["max_brief_chars"], 17000)
        self.assertEqual(t888["alert_level"], "critical")
        self.assertEqual(len(rep["alerts"]), 1)
        self.assertEqual(rep["alerts"][0]["task_id"], "T888")
        self.assertTrue(rep["alerts"][0]["auto_opt_eligible"])

        # Dismiss alert and re-verify it disappears cleanly
        dismiss_token_alert(self.cfg.state_dir, "T888")
        rep2 = collect_task_token_report(
            self.cfg,
            tasks=tasks,
            codex_session_roots=[codex_sess_dir],
            agy_brain_dir=agy_brain_dir,
            force_refresh=True,
        )
        self.assertEqual(rep2["alerts"], [])
        self.assertTrue(rep2["by_task"]["T888"]["dismissed"])

        # Batch dismiss works idempotently
        dis = dismiss_token_alerts_batch(self.cfg.state_dir, ["T888", "T889"])
        self.assertEqual(dis, ["T888", "T889"])

    def test_large_extended_task_and_review_briefs_stay_bounded(self) -> None:
        task = {
            "id": "T990",
            "title": "大型 25 子任务延展任务",
            "repo": "CROSS",
            "description": "需求说明 " * 1500,  # ~7500 chars
            "attachments": [],
        }
        many_subs = [
            {
                "id": f"T990-s{i}",
                "subtask_kind": "task",
                "status": "done",
                "repo": "backend-svc" if i % 2 == 0 else "client-app",
                "title": f"子任务 {i} 的实现与回归",
                "scope_summary": "非常长的职责边界描述 " * 15,
                "write_scope": [f"src/mod_{i}_{j}.rs" for j in range(6)],
                "summary": "非常长的交付总结描述 " * 20,
                "artifacts": [f"art_{i}_{j}.rs" for j in range(5)],
                "prompt": "实现细节 " * 300,
                "test_cases": [
                    {
                        "id": f"TC-{k:02d}",
                        "title": f"用例 {k}",
                        "scenario": "非常长的场景描述 " * 60,
                        "expected": "非常长的预期结果 " * 60,
                        "kind": "integration",
                        "fidelity": "L3",
                        "dimension": "fault",
                        "mocks": [],
                    }
                    for k in range(1, 13)
                ],
            }
            for i in range(1, 26)
        ]
        huge_active_scopes = "\n".join(f"- T{100+i}-s1 (repo): {'src/file.rs, ' * 20}" for i in range(30))
        ext_planner = build_planner_prompt(
            task,
            self.cfg,
            active_scopes_summary=huge_active_scopes,
            context_block="",
            existing_subtasks=many_subs,
            extension_requirement="新增一项延展需求",
            next_subtask_seq=26,
        )
        # Even with 25 historical subtasks + 5KB active scopes + 7.5KB task desc, dynamic sections stay tightly bounded
        self.assertLess(len(ext_planner), 14500, f"Extended planner bloated: {len(ext_planner)}")
        self.assertIn("早期已完成子任务 (15 个", ext_planner)

        review_b = build_test_review_prompt(
            task,
            many_subs[0],
            context_block="",
            all_subtasks=many_subs,
        )
        self.assertLess(len(review_b), 12000, f"Test review bloated on 25-subtask + 12 verbose TCs: {len(review_b)}")
        self.assertIn("其他仓库子任务", review_b)
        self.assertIn("任务描述已截断", review_b)

    def test_models_config_update_and_dynamic_prompt_routing(self) -> None:
        from herdr_fleet.config import load_config, update_models_config

        # Re-enable openai-api and attach bidirectional balancing via update_models_config
        res = update_models_config(
            self.cfg,
            fleet_roles={
                "simple_planner_profile": "think-pro-api",
                "reviewer_profile": "think-lite-api",
            },
            auth_pools={
                "openai-api": {"max_concurrent": 20, "cooldown_sec": 300, "priority": 10},
            },
            profiles={
                "architect": {
                    "weight": 1,
                    "balance_with": ["think-pro-api"],
                    "balance_strategy": "least_loaded",
                },
                "think-pro-api": {
                    "max_concurrent": 12,
                    "weight": 1,
                    "balance_with": ["architect"],
                    "balance_strategy": "least_loaded",
                },
            },
        )
        self.assertEqual(res["fleet_roles"]["simple_planner_profile"], "think-pro-api")
        self.assertEqual(self.cfg.auth_pools["openai-api"].max_concurrent, 20)
        self.assertEqual(self.cfg.profiles["architect"].balance_with, ["think-pro-api"])
        self.assertIn("CODEX_HOME", self.cfg.profiles["think-pro-api"].env)

        reloaded = load_config(self.cfg.config_path, self.cfg.state_dir)
        self.assertEqual(reloaded.auth_pools["openai-api"].max_concurrent, 20)
        self.assertEqual(reloaded.profiles["architect"].balance_with, ["think-pro-api"])

        # Dynamic planner prompt must now include enabled think-pro-api / think-lite-api and stay within budget
        task = {
            "id": "T902",
            "title": "验证动态模型路由",
            "repo": "herdr-fleet",
            "description": "检查 Codex OpenAI API 开启后的提示词分流",
            "attachments": [],
        }
        p_ctx = build_planner_context_bundle(self.cfg.contexts_dir, task_repo="herdr-fleet", title=task["title"], description=task["description"])
        planner_b = build_planner_prompt(task, self.cfg, context_block=p_ctx["markdown"])
        self.assertIn("think-pro-api", planner_b)
        self.assertIn("think-lite-api", planner_b)
        self.assertLessEqual(len(planner_b), 4500, f"Planner brief exceeded budget: {len(planner_b)} chars")

    def test_plan_conciseness_gate_hard_cap_soft_warn_and_dedup(self) -> None:
        with FleetDB(self.cfg.db_path) as db:
            # 1) Soft warn range (2200 < len <= 3000) succeeds and logs plan_conciseness_warn
            t1 = db.create_task("Soft warn plan", "herdr-fleet")
            soft_prompt = "\n".join(
                f"- 独立契约项 {i:02d}：校验模块 M{i:02d} 的状态机不变量与失败回滚路径 {i * 37}."
                for i in range(1, 62)
            )
            self.assertGreater(len(soft_prompt), SOFT_SUBTASK_PROMPT_WARN_CHARS)
            self.assertLessEqual(len(soft_prompt), MAX_SUBTASK_PROMPT_CHARS)
            saved = apply_plan(
                self.cfg,
                db,
                t1["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Soft warn subtask",
                            "repo": "herdr-fleet",
                            "write_scope": ["herdr_fleet/db.py"],
                            "profile": "fast-exec",
                            "prompt": soft_prompt,
                        }
                    ]
                },
            )
            self.assertEqual(len(saved), 1)
            events = db.recent_events(task_id=t1["id"])
            self.assertTrue(any(e["kind"] == "plan_conciseness_warn" for e in events))

            # 2) Hard cap (>3000 chars) rejected with refs/ escape-hatch guidance
            t2 = db.create_task("Oversized plan", "herdr-fleet")
            huge_prompt = "\n".join(
                f"- 冗长条文 {i:03d}：在模块 K{i:03d} 中检查参数 V{i:03d} 并执行额外校验 {i * 19}."
                for i in range(1, 95)
            )
            self.assertGreater(len(huge_prompt), MAX_SUBTASK_PROMPT_CHARS)
            with self.assertRaisesRegex(ValueError, "refs/.*_spec\\.md"):
                apply_plan(
                    self.cfg,
                    db,
                    t2["id"],
                    {
                        "subtasks": [
                            {
                                "id": "s1",
                                "title": "Huge prompt",
                                "repo": "herdr-fleet",
                                "write_scope": ["herdr_fleet/db.py"],
                                "profile": "fast-exec",
                                "prompt": huge_prompt,
                            }
                        ]
                    },
                )

            # 3) Intra-prompt self-duplication (mixed punctuation, like T045-s3) rejected
            t3 = db.create_task("Self-dup plan", "herdr-fleet")
            dup_prompt = (
                "改造提示词红线。\n"
                + ("\n".join(f"- 独立改动点 {i}：更新模块 F{i} 的配置与字段校验逻辑。" for i in range(1, 22)))
                + "\n1. Planner：严禁规划用 Mock、Stub、FakeRuntime、回环桩或手写 JSON 替代真实组件。\n"
                + "2. Worker：严禁用 Mock/Stub/FakeRuntime/回环桩替代真实进程。\n"
                + "3. QA：严禁在用例中用 Mock、Stub、FakeRuntime、回环桩替代核心组件。\n"
            )
            with self.assertRaisesRegex(ValueError, "同篇内规则复读"):
                apply_plan(
                    self.cfg,
                    db,
                    t3["id"],
                    {
                        "subtasks": [
                            {
                                "id": "s1",
                                "title": "Self-dup prompt",
                                "repo": "herdr-fleet",
                                "write_scope": ["herdr_fleet/prompts.py"],
                                "profile": "fast-exec",
                                "prompt": dup_prompt,
                            }
                        ]
                    },
                )

            # 4) Cross-subtask copy-paste (>=5 identical lines & >=300 chars) rejected
            t4 = db.create_task("Cross-dup plan", "herdr-fleet")
            shared_block = "\n".join(
                f"公共背景段落第 {i} 行：这里详细复述了整个跨仓架构的历史沿革、目录结构、环境依赖清单与发布流程约束说明，每行长度稳定超过七十个字符。"
                for i in range(1, 7)
            )
            with self.assertRaisesRegex(ValueError, "跨子任务复制粘贴"):
                apply_plan(
                    self.cfg,
                    db,
                    t4["id"],
                    {
                        "subtasks": [
                            {
                                "id": "s1",
                                "title": "Sub 1",
                                "repo": "herdr-fleet",
                                "write_scope": ["herdr_fleet/a.py"],
                                "profile": "fast-exec",
                                "prompt": f"子任务1目标。\n{shared_block}",
                            },
                            {
                                "id": "s2",
                                "title": "Sub 2",
                                "repo": "herdr-fleet",
                                "write_scope": ["herdr_fleet/b.py"],
                                "profile": "fast-exec",
                                "prompt": f"子任务2目标。\n{shared_block}",
                            },
                        ]
                    },
                )

            # 5) Oversized scope_summary rejected
            with self.assertRaisesRegex(ValueError, "scope_summary"):
                apply_plan(
                    self.cfg,
                    db,
                    t4["id"],
                    {
                        "subtasks": [
                            {
                                "id": "s1",
                                "title": "Long scope",
                                "repo": "herdr-fleet",
                                "write_scope": ["herdr_fleet/a.py"],
                                "scope_summary": "边界描述" * 80,
                                "profile": "fast-exec",
                                "prompt": "短任务书",
                            }
                        ]
                    },
                )

    def test_qa_publish_test_plan_conciseness_and_report_compaction(self) -> None:
        herdr = _FakeHerdrClient()
        with FleetDB(self.cfg.db_path) as db:
            t = db.create_task("QA conciseness task", "herdr-fleet")
            saved = apply_plan(
                self.cfg,
                db,
                t["id"],
                {
                    "subtasks": [
                        {
                            "id": "s1",
                            "title": "Unit module",
                            "repo": "herdr-fleet",
                            "write_scope": ["herdr_fleet/db.py"],
                            "profile": "fast-exec",
                            "qa_mode": "pre_impl",
                            "prompt": "实现精简数据校验与迁移。",
                        }
                    ]
                },
            )
            sid = saved[0]["id"]

            # Reject >200 char scenario in qa_publish
            with self.assertRaisesRegex(ValueError, "测试用例精简门禁拦截"):
                publish_qa_design(
                    self.cfg,
                    db,
                    herdr,
                    target_id=sid,
                    test_cases=[
                        {
                            "id": "TC-01",
                            "title": "过长场景",
                            "scenario": "非常冗长的场景描述" * 30,
                            "expected": "ok",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "happy",
                            "mocks": [],
                        }
                    ],
                    auto_dispatch=False,
                )

            # Reject >80 char verbose mock essay in submit_test_plan
            with self.assertRaisesRegex(ValueError, "mock 描述过长"):
                submit_test_plan(
                    self.cfg,
                    db,
                    herdr,
                    subtask_id=sid,
                    test_cases=[
                        {
                            "id": "TC-01",
                            "title": "啰嗦mock",
                            "scenario": "调用校验函数",
                            "expected": "抛 ValueError",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "boundary",
                            "mocks": ["这是一段非常长的解释性废话用于说明为什么这里不启动真实后端服务只用内存桩" * 3],
                        }
                    ],
                    trigger_review=False,
                )

            # Reject >10 cases
            with self.assertRaisesRegex(ValueError, "超过上限 10 条"):
                publish_qa_design(
                    self.cfg,
                    db,
                    herdr,
                    target_id=sid,
                    test_cases=[
                        {
                            "id": f"TC-{i:02d}",
                            "title": f"用例 {i}",
                            "scenario": f"校验场景 {i}",
                            "expected": f"断言 {i} 通过",
                            "kind": "unit",
                            "fidelity": "L1",
                            "dimension": "happy",
                            "mocks": [],
                        }
                        for i in range(1, 12)
                    ],
                    auto_dispatch=False,
                )

            # Compact valid QA cases publish cleanly
            pub = publish_qa_design(
                self.cfg,
                db,
                herdr,
                target_id=sid,
                test_cases=[
                    {
                        "id": "TC-01",
                        "title": "正常校验",
                        "scenario": "合法输入调用校验函数",
                        "expected": "返回空告警列表",
                        "kind": "unit",
                        "fidelity": "L1",
                        "dimension": "happy",
                        "mocks": ["none"],
                    }
                ],
                auto_dispatch=False,
            )
            self.assertEqual(pub["total_test_cases"], 1)

            # report_subtask non-blocking compaction on huge summary & evidence
            huge_summary = "完成了大量改动并验证通过。" * 80
            huge_evidence = "测试输出日志详情一行又一行。" * 50
            self.assertGreater(len(huge_summary), MAX_REPORT_SUMMARY_CHARS)
            self.assertGreater(len(huge_evidence), MAX_TEST_EVIDENCE_CHARS)
            rep = report_subtask(
                self.cfg,
                db,
                herdr,
                subtask_id=sid,
                status="done",
                summary=huge_summary,
                test_results=[
                    {
                        "id": "TC-01",
                        "status": "pass",
                        "evidence": huge_evidence,
                    }
                ],
                auto_dispatch=False,
            )
            self.assertLessEqual(len(rep["subtask"]["summary"]), MAX_REPORT_SUMMARY_CHARS)
            self.assertLessEqual(len(rep["subtask"]["test_cases"][0]["evidence"]), MAX_TEST_EVIDENCE_CHARS)

            # Planner & QA prompts include compact authoring instructions and stay in budget
            qa_p = build_qa_design_prompt(
                t,
                [saved[0]],
                self.cfg,
                mode="pre_impl",
                target_id=sid,
                all_subtasks=[saved[0]],
            )
            self.assertIn("紧凑用例硬门禁", qa_p)
            self.assertIn(str(MAX_TEST_CASE_FIELD_CHARS), qa_p)
            pl_p = build_planner_prompt(t, self.cfg)
            self.assertIn("任务书精简四段式", pl_p)
            self.assertIn("3,000 字", pl_p)


if __name__ == "__main__":
    unittest.main()
