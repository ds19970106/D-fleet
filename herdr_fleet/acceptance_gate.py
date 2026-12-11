"""Task-level live-run acceptance gate validation engine for herdr-fleet.

Zero external dependencies, deterministic, and strongly typed single source of truth
for enforcing real end-to-end verification at task-level acceptance boundaries
while preserving L1/L2 unit testing and local fault injection for unit subtasks.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Any

from .db import VALID_ACCEPTANCE_TIERS, VALID_TEST_FIDELITIES

FIDELITY_ORDER: dict[str, int] = {
    "L0": 0,
    "L1": 1,
    "L2": 2,
    "L3": 3,
    "L4": 4,
    "L5": 5,
}

VALID_GATE_STAGES: tuple[str, ...] = ("test_plan", "qa_publish", "test_review", "report")

_NO_MOCK_MARKERS: frozenset[str] = frozenset(
    {
        "",
        "none",
        "no",
        "null",
        "n/a",
        "no mock",
        "zero mock",
        "无",
        "无mock",
        "无 mock",
        "零mock",
        "零 mock",
    }
)

_TASK_ACCEPTANCE_KEYWORD_RE = re.compile(
    r"(?:"
    r"(?<![a-z0-9])integrator(?![a-z0-9])"
    r"|任务级.{0,12}验收"
    r"|收口.{0,6}验收"
    r"|终态验收"
    r"|终态验证"
    r"|终态复测"
    r"|全量集成验收"
    r"|端到端集成验收"
    r"|端到端验收"
    r"|全链路验收"
    r"|跨仓.{0,8}集成验收"
    r"|task[-_\s]?level\s+acceptance"
    r"|(?<![a-z0-9])e2e.{0,8}验收"
    r")",
    re.IGNORECASE,
)

_EXEMPT_L4_RE = re.compile(r"(?:免\s*L4|无终端用户可见面)", re.IGNORECASE)

_L4_REPO_RE = re.compile(r"(?:^|[_-])(?:clients?|proxy|frontend|ui|studio)(?:$|[_-])", re.IGNORECASE)

_L4_TEXT_RE = re.compile(
    r"(?:"
    r"3d\s*渲染"
    r"|真渲染"
    r"|渲染客户端"
    r"|客户端交互"
    r"|看板交互"
    r"|ui\s*交互"
    r"|ui\s*渲染"
    r"|截图核验"
    r"|png\s*截图"
    r"|视觉核验"
    r"|真浏览器"
    r"|3d\s*画面"
    r"|游戏画面"
    r"|画面表现"
    r"|画面一致性"
    r"|画面.{0,6}(?:验收|核验|校验|验证|截图|渲染)"
    r"|客户端.{0,6}(?:画面|渲染|交互)"
    r")",
    re.IGNORECASE,
)

_MULTI_SERVICE_TEXT_RE = re.compile(
    r"(?:跨仓|多服务联调|跨服务联调|多仓联调|双仓联调)",
    re.IGNORECASE,
)

_SERVICE_FAMILY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("gateway", re.compile(r"(?<![a-z0-9_-])(?:[a-z0-9]+[_-])?(?:gateway|proxy)(?![a-z0-9_-])", re.IGNORECASE)),
    ("backend", re.compile(r"(?<![a-z0-9_-])(?:[a-z0-9]+[_-])?(?:backend|api|admin)(?![a-z0-9_-])", re.IGNORECASE)),
    ("cli", re.compile(r"(?<![a-z0-9_-])(?:[a-z0-9]+[_-])?cli(?![a-z0-9_-])", re.IGNORECASE)),
    ("server", re.compile(r"(?<![a-z0-9_-])(?:[a-z0-9]+[_-])?(?:server|daemon)(?![a-z0-9_-])", re.IGNORECASE)),
    ("worker", re.compile(r"(?<![a-z0-9_-])(?:[a-z0-9]+[_-])?(?:worker|orchestrator)(?![a-z0-9_-])", re.IGNORECASE)),
    ("sandbox", re.compile(r"(?<![a-z0-9_-])sandbox(?![a-z0-9_-])", re.IGNORECASE)),
)

# Forbidden core-link mock / stub / bypass patterns (checked BEFORE whitelist)
_FORBIDDEN_MOCK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("LoopbackAdminStub", re.compile(r"loopbackadminstub", re.IGNORECASE)),
    ("LoopbackStub", re.compile(r"loopback[a-z0-9_]*stub", re.IGNORECASE)),
    ("FakeContainerRuntime", re.compile(r"fakecontainerruntime", re.IGNORECASE)),
    ("FakeRuntime", re.compile(r"fakeruntime", re.IGNORECASE)),
    ("FakeHerdrClient", re.compile(r"fakeherdrclient", re.IGNORECASE)),
    ("MockServer", re.compile(r"mock[a-z0-9_]*server", re.IGNORECASE)),
    ("local_bridge", re.compile(r"local[_-][a-z0-9_]+[_-]bridge", re.IGNORECASE)),
    ("json_stub", re.compile(r"json[_-]stub", re.IGNORECASE)),
    ("in_memory", re.compile(r"in[_-]memory", re.IGNORECASE)),
    ("--headless", re.compile(r"--headless\b", re.IGNORECASE)),
    ("RENDERING=0", re.compile(r"[a-z0-9_]*rendering\s*=\s*0", re.IGNORECASE)),
    ("backend=local", re.compile(r"backend\s*=\s*[\"']?local[\"']?", re.IGNORECASE)),
    ("stub", re.compile(r"stub", re.IGNORECASE)),
    ("mock", re.compile(r"mock", re.IGNORECASE)),
    ("fake", re.compile(r"fake", re.IGNORECASE)),
    ("loopback", re.compile(r"loopback", re.IGNORECASE)),
    ("dummy", re.compile(r"dummy", re.IGNORECASE)),
    ("shim", re.compile(r"shim", re.IGNORECASE)),
    ("handcrafted", re.compile(r"handcrafted", re.IGNORECASE)),
    ("canned", re.compile(r"canned", re.IGNORECASE)),
    ("回环桩", re.compile(r"回环桩")),
    ("本地桩", re.compile(r"本地桩")),
    ("内存桩", re.compile(r"内存桩")),
    ("手写JSON", re.compile(r"(?:手写.{0,12}json|json.{0,12}手写)", re.IGNORECASE)),
    ("假数据", re.compile(r"假数据")),
    ("模拟", re.compile(r"模拟")),
)

# Strict whitelist for irreversible external production write side-effect isolation ONLY
_ALLOWED_MOCK_PREFIXES: tuple[str, ...] = (
    "external_write_isolation:",
    "prod_write_isolation:",
)

_ALLOWED_MOCK_KEYWORDS_RE = re.compile(
    r"(?:"
    r"staging_test_table"
    r"|sandbox_test_table"
    r"|test_table"
    r"|测试表"
    r"|dry[_-]run"
    r"|不可逆外部生产写"
    r"|外部生产写副作用隔离"
    r"|billing_dry_run"
    r"|prod_account_isolation"
    r")",
    re.IGNORECASE,
)

# Report checks declaration-card core mock patterns (explicit core-link stubs/bypasses)
_CHECKS_CORE_MOCK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("LoopbackAdminStub", re.compile(r"loopbackadminstub", re.IGNORECASE)),
    ("LoopbackStub", re.compile(r"loopback[a-z0-9_]*stub", re.IGNORECASE)),
    ("FakeContainerRuntime", re.compile(r"fakecontainerruntime", re.IGNORECASE)),
    ("FakeRuntime", re.compile(r"fakeruntime", re.IGNORECASE)),
    ("FakeHerdrClient", re.compile(r"fakeherdrclient", re.IGNORECASE)),
    ("MockServer", re.compile(r"mock[a-z0-9_]*server", re.IGNORECASE)),
    ("local_bridge", re.compile(r"local[_-][a-z0-9_]+[_-]bridge", re.IGNORECASE)),
    ("local_loopback_admin_stub", re.compile(r"local[_-]loopback[_-]admin[_-]stub", re.IGNORECASE)),
    ("temp_external_cli_shim", re.compile(r"temp[_-][a-z0-9_]+[_-]cli[_-]shim", re.IGNORECASE)),
    ("本地回环桩", re.compile(r"本地回环桩")),
    ("回环桩", re.compile(r"回环桩")),
    ("本地桩", re.compile(r"本地桩")),
    ("内存桩", re.compile(r"内存桩")),
    ("手写理想JSON", re.compile(r"手写.{0,8}json", re.IGNORECASE)),
    ("RENDERING=0", re.compile(r"[a-z0-9_]*rendering\s*=\s*0", re.IGNORECASE)),
    ("backend=local", re.compile(r"backend\s*=\s*[\"']?local[\"']?", re.IGNORECASE)),
)

_CHECKS_MOCK_SECTION_RE = re.compile(
    r"(?:mock\s*[/／、]\s*绕过(?:边界|项)?|mock\s*边界|mock\s*项)[*_`~\s]*(?:[:：|]\s*)(.+)",
    re.IGNORECASE,
)

_ENV_GAP_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("INCONCLUSIVE", re.compile(r"(?<![a-z0-9])inconclusive(?![a-z0-9])", re.IGNORECASE)),
    ("缺少实盘环境", re.compile(r"缺少.{0,8}(?:实盘|真实|云端|测试)环境")),
    ("环境缺口", re.compile(r"(?:实盘)?环境缺口")),
    ("实盘缺口", re.compile(r"实盘缺口")),
    ("未执行实盘", re.compile(r"(?:未执行|未跑|未能执行|无法执行)实盘")),
    ("跳过实盘", re.compile(r"跳过.{0,6}实盘")),
)

_CLAUSE_DELIM_RE = re.compile(r"[\n。；;，,|！!？?]")
_PREFIX_NEGATION_RE = re.compile(
    r"(?:"
    r"严禁|禁止|禁用|杜绝|摒弃|清除|消除|移除|去除|去掉"
    r"|未使用|未采用|未启用|未引入|未依赖|未跳过|未出现|不存在|没有"
    r"|不依赖|不使用|不采用|不得使用|严禁使用|禁止使用"
    r"|(?:^|(?<=[\s(/（【\[]))(?:无|零|非|未|不)"
    r"|\b(?:no|without|zero|never|forbid(?:den)?|ban(?:ned)?|prohibit(?:ed)?|not\s+using|eliminated|removed)\b"
    r"|(?<![a-z])non-"
    r")",
    re.IGNORECASE,
)
_POSITIVE_ACTION_AFTER_NEG_RE = re.compile(
    r"(?:"
    r"但是|但|不过|除了|改用|改为|仅用|仅使用|仍使用|仍采用|使用了|采用了|启用了|挂载了|注入了|通过|借助|基于"
    r"|(?<![未不非禁])(?:使用|采用|启用|挂载|注入|引入)"
    r"|\b(?:but|however|except|using|via|with)\b"
    r")",
    re.IGNORECASE,
)
_SUFFIX_NEGATION_RE = re.compile(
    r"^\s*[:：=]\s*(?:无|零|没有|不存在|none|n/a|false|0)(?=$|[\s,，。;；|/（()）\[\]])",
    re.IGNORECASE,
)


@dataclass
class AcceptanceViolation:
    code: str
    severity: str = "P0"
    tc_id: str = ""
    field: str = ""
    message: str = ""
    remediation: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity,
            "tc_id": self.tc_id,
            "field": self.field,
            "message": self.message,
            "remediation": self.remediation,
        }


@dataclass
class AcceptanceGateResult:
    passed: bool
    is_task_level: bool
    stage: str
    required_min_fidelity: str
    highest_fidelity: str
    violations: list[AcceptanceViolation] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "is_task_level": self.is_task_level,
            "stage": self.stage,
            "required_min_fidelity": self.required_min_fidelity,
            "highest_fidelity": self.highest_fidelity,
            "violations": [v.to_dict() for v in self.violations],
        }

    def format_error(self) -> str:
        if self.passed and not self.violations:
            return ""
        header = (
            f"任务级实盘验收门禁拦截（stage={self.stage}, "
            f"最低要求={self.required_min_fidelity or 'N/A'}, "
            f"当前最高={self.highest_fidelity or '未声明'}, "
            f"共 {len(self.violations)} 项违规）："
        )
        lines = [header]
        for v in self.violations:
            tc_label = v.tc_id or "GLOBAL"
            lines.append(f"- [{v.code}] {tc_label}: {v.message} -> 整改: {v.remediation}")
        return "\n".join(lines)


class AcceptanceGateError(ValueError):
    """Structured ValueError raised when task-level live-run acceptance gate fails."""

    def __init__(self, result: AcceptanceGateResult) -> None:
        self.result = result
        super().__init__(result.format_error())


def _is_core_subtask(subtask: dict[str, Any]) -> bool:
    kind = str(subtask.get("subtask_kind") or "task").strip().lower()
    return kind in ("", "task")


def _normalize_fidelity_value(raw: Any) -> str:
    s = str(raw or "").strip().upper()
    return s if s in VALID_TEST_FIDELITIES else ""


def _extract_mocks_list(raw: Any) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, str):
        s = raw.strip()
        if s.lower() in _NO_MOCK_MARKERS:
            return []
        parts = [p.strip() for p in s.replace("，", ",").split(",") if p.strip()]
        return [p for p in parts if p.lower() not in _NO_MOCK_MARKERS]
    if isinstance(raw, (list, tuple, set)):
        out: list[str] = []
        for item in raw:
            t = str(item or "").strip()
            if t and t.lower() not in _NO_MOCK_MARKERS:
                out.append(t)
        return out
    return []


def _highest_fidelity(test_cases: list[dict[str, Any]]) -> str:
    best = ""
    best_rank = -1
    for tc in test_cases:
        fid = _normalize_fidelity_value(tc.get("fidelity") or tc.get("level"))
        if fid:
            rank = FIDELITY_ORDER[fid]
            if rank > best_rank:
                best_rank = rank
                best = fid
    return best


def _is_negated_occurrence(text: str, start: int, end: int) -> bool:
    """Return True if text[start:end] is explicitly negated in its local clause."""
    # Check suffix negation for field-style labels like "环境缺口：无" / "INCONCLUSIVE: none"
    if _SUFFIX_NEGATION_RE.match(text[end:]):
        return True

    # Walk backwards to the start of the current clause
    clause_start = 0
    for m in _CLAUSE_DELIM_RE.finditer(text, 0, start):
        clause_start = m.end()
    prefix = text[clause_start:start]

    # Narrow after label colon (e.g. "Mock / 绕过：LoopbackAdminStub" -> "")
    last_colon = max(prefix.rfind(":"), prefix.rfind("："))
    if last_colon != -1:
        prefix = prefix[last_colon + 1 :]

    # If '/' separates sub-clauses and the right side introduces a positive action verb,
    # do not let a negation on the left side leak across '/'.
    last_slash = max(prefix.rfind("/"), prefix.rfind("／"))
    if last_slash != -1:
        after_slash = prefix[last_slash + 1 :]
        if _POSITIVE_ACTION_AFTER_NEG_RE.search(after_slash) and not _PREFIX_NEGATION_RE.search(after_slash):
            prefix = after_slash

    neg_matches = list(_PREFIX_NEGATION_RE.finditer(prefix))
    if not neg_matches:
        return False

    # Verify no reversal/positive action appears after the last negation marker
    # Search in `prefix` starting at neg end so negative lookbehinds still see preceding chars.
    if _POSITIVE_ACTION_AFTER_NEG_RE.search(prefix, neg_matches[-1].end()):
        return False
    return True


def is_task_level_acceptance_subtask(
    subtask: dict[str, Any],
    *,
    task: dict[str, Any] | None = None,
    all_task_subtasks: list[dict[str, Any]] | None = None,
) -> bool:
    """Determine whether a subtask is a task-level acceptance closing node."""
    del task  # reserved for signature stability & future task-level metadata
    if not isinstance(subtask, dict):
        return False

    if not _is_core_subtask(subtask):
        return False

    qa_mode = str(subtask.get("qa_mode") or "").strip().lower()
    if qa_mode == "post_design":
        return False

    tier = str(subtask.get("acceptance_tier") or "").strip().lower()
    if tier == "task_acceptance":
        return True
    if tier == "unit":
        return False

    # Legacy compatibility: unannotated subtasks must be closing nodes (depends_on non-empty
    # or single-core-subtask task) AND hit strong task-level acceptance keywords.
    has_deps = bool(subtask.get("depends_on"))
    is_single_core = False
    if all_task_subtasks is not None:
        core_count = sum(
            1 for s in all_task_subtasks if isinstance(s, dict) and _is_core_subtask(s)
        )
        is_single_core = core_count == 1

    if not (has_deps or is_single_core):
        return False

    title = str(subtask.get("title") or "")
    scope_summary = str(subtask.get("scope_summary") or "")
    combined = f"{title} {scope_summary}".strip()
    if not combined:
        return False

    return bool(_TASK_ACCEPTANCE_KEYWORD_RE.search(combined))


def determine_min_fidelity(
    subtask: dict[str, Any],
    *,
    task: dict[str, Any] | None = None,
    all_task_subtasks: list[dict[str, Any]] | None = None,
) -> str:
    """Derive minimum required fidelity (L2/L3/L4) for a task-level acceptance subtask."""
    repos: set[str] = set()
    modules: set[str] = set()
    write_scopes: list[str] = []

    def _collect_sub(sub: dict[str, Any]) -> None:
        r = str(sub.get("repo") or "").strip()
        if r and r.upper() != "CROSS":
            repos.add(r.lower())
        for mod in sub.get("modules") or []:
            ms = str(mod or "").strip().lower()
            if ms:
                modules.add(ms)
        for ws in sub.get("write_scope") or []:
            ws_str = str(ws or "").strip().replace("\\", "/").lower()
            if ws_str:
                write_scopes.append(ws_str)

    if isinstance(subtask, dict):
        _collect_sub(subtask)
    if all_task_subtasks:
        for s in all_task_subtasks:
            if isinstance(s, dict) and _is_core_subtask(s):
                _collect_sub(s)
    if isinstance(task, dict):
        t_repo = str(task.get("repo") or "").strip()
        if t_repo and t_repo.upper() != "CROSS":
            repos.add(t_repo.lower())

    sub_text = " ".join(
        str(subtask.get(k) or "") for k in ("title", "scope_summary", "prompt")
    ) if isinstance(subtask, dict) else ""
    task_text = " ".join(
        str(task.get(k) or "") for k in ("title", "description")
    ) if isinstance(task, dict) else ""
    combined_text = f"{sub_text}\n{task_text}"

    exempt_l4 = bool(_EXEMPT_L4_RE.search(combined_text))

    # 1. UI / 3D rendering / client / dashboard interaction -> L4 (unless explicitly exempted)
    if not exempt_l4:
        if any(_L4_REPO_RE.search(r) for r in repos):
            return "L4"
        if any("frontend-client" in m for m in modules):
            return "L4"
        if any("dashboard.html" in ws for ws in write_scopes):
            return "L4"
        if _L4_TEXT_RE.search(combined_text):
            return "L4"

    # 2. Cross-repo or multi-service integration -> L3
    if isinstance(task, dict) and str(task.get("repo") or "").strip().upper() == "CROSS":
        return "L3"
    if len(repos) >= 2:
        return "L3"

    # Only infer multi-service L3 from text mentions when no repo is bound or the bound repo
    # itself belongs to a runtime service family (prevents single-repo internal CLI/tooling
    # repos like `herdr-fleet` from falsely escalating to L3 when describing cross-service rules).
    is_service_repo_scope = (not repos) or any(
        r == "core-app" or any(pat.search(r) for _, pat in _SERVICE_FAMILY_PATTERNS)
        for r in repos
    )
    if is_service_repo_scope:
        matched_families: set[str] = set()
        repo_and_text = " ".join(sorted(repos)) + "\n" + combined_text
        for fam, pat in _SERVICE_FAMILY_PATTERNS:
            if pat.search(repo_and_text):
                matched_families.add(fam)
        if len(matched_families) >= 2:
            return "L3"
        if _MULTI_SERVICE_TEXT_RE.search(sub_text):
            return "L3"

    # 3. Single-repo internal engineering / CLI / orchestration -> L2 (never L0/L1)
    return "L2"


def classify_mock_entry(entry: str) -> tuple[bool, str]:
    """Classify a mock/stub entry for task-level acceptance.

    Returns (is_allowed, reason). Only strict irreversible external production write
    isolation entries WITHOUT any core-link mock/stub tokens are allowed.
    """
    text = str(entry or "").strip()
    if not text:
        return False, "empty_mock_entry"

    # Reject any core-link mock/stub/bypass feature first (blocks piggybacked mixed entries)
    for label, pat in _FORBIDDEN_MOCK_PATTERNS:
        if pat.search(text):
            return False, f"forbidden_core_mock:{label}"

    lower = text.lower()
    for prefix in _ALLOWED_MOCK_PREFIXES:
        if lower.startswith(prefix):
            target = text[len(prefix) :].strip()
            if target:
                return True, "allowed_external_write_isolation"
            return False, "empty_isolation_target"

    if _ALLOWED_MOCK_KEYWORDS_RE.search(text):
        return True, "allowed_external_write_isolation"

    return False, "not_in_external_write_isolation_whitelist"


def _scan_checks_for_core_mocks(checks: str) -> list[tuple[str, str]]:
    """Find non-negated forbidden core mock mentions in checks text."""
    if not checks or not checks.strip():
        return []
    hits: list[tuple[str, str]] = []
    seen_labels: set[str] = set()

    for label, pat in _CHECKS_CORE_MOCK_PATTERNS:
        for m in pat.finditer(checks):
            if not _is_negated_occurrence(checks, m.start(), m.end()):
                if label not in seen_labels:
                    seen_labels.add(label)
                    hits.append((label, m.group(0)))
                break

    # Also inspect explicit "Mock / 绕过" declaration-card lines for any other non-whitelisted mock item
    for line in checks.splitlines():
        sec_m = _CHECKS_MOCK_SECTION_RE.search(line)
        if not sec_m:
            continue
        raw_val = sec_m.group(1).strip()
        if not raw_val or raw_val.lower() in _NO_MOCK_MARKERS:
            continue
        # Split declaration line into items and check each non-negated item
        pos = 0
        for part in re.split(r"[,，;；|]", raw_val):
            seg = part.strip()
            part_start = raw_val.find(part, pos)
            pos = part_start + len(part) if part_start != -1 else pos
            if not seg or seg.lower() in _NO_MOCK_MARKERS:
                continue
            # Check if the segment itself starts with explicit negation like "无 Mock" / "零绕过" / "禁止 ..."
            if _PREFIX_NEGATION_RE.match(seg):
                # Still verify no reversal verb introduced a real mock inside the same segment
                first_neg = _PREFIX_NEGATION_RE.match(seg)
                rest = seg[first_neg.end() :] if first_neg else ""
                if not _POSITIVE_ACTION_AFTER_NEG_RE.search(rest):
                    continue
            for label, pat in _FORBIDDEN_MOCK_PATTERNS:
                m = pat.search(seg)
                if m and not _is_negated_occurrence(seg, m.start(), m.end()):
                    if label not in seen_labels:
                        seen_labels.add(label)
                        hits.append((label, seg[:80]))
                    break

    return hits


def _scan_text_for_env_gap(text: str) -> tuple[str, str] | None:
    """Return (label, matched_text) if text contains a non-negated environment gap / INCONCLUSIVE."""
    if not text or not text.strip():
        return None
    for label, pat in _ENV_GAP_PATTERNS:
        for m in pat.finditer(text):
            if not _is_negated_occurrence(text, m.start(), m.end()):
                return label, m.group(0)
    return None


def validate_task_level_acceptance(
    *,
    subtask: dict[str, Any],
    test_cases: list[dict[str, Any]] | None,
    stage: str,
    task: dict[str, Any] | None = None,
    all_task_subtasks: list[dict[str, Any]] | None = None,
    checks: str = "",
    summary: str = "",
    report_status: str = "",
) -> AcceptanceGateResult:
    """Validate task-level live-run acceptance constraints across pipeline stages.

    Stages: 'test_plan', 'qa_publish', 'test_review', 'report'.
    Unit-level subtasks and non-core/post_design subtasks are always bypassed.
    Report stage with status 'blocked' or 'failed' is bypassed to allow honest gap reporting.
    """
    clean_stage = str(stage or "").strip().lower()
    if clean_stage not in VALID_GATE_STAGES:
        raise ValueError(
            f"Invalid acceptance gate stage {stage!r}. Expected one of {VALID_GATE_STAGES}"
        )

    cases = [tc for tc in (test_cases or []) if isinstance(tc, dict)]
    highest_fid = _highest_fidelity(cases)

    is_task_level = is_task_level_acceptance_subtask(
        subtask, task=task, all_task_subtasks=all_task_subtasks
    )
    if not is_task_level:
        return AcceptanceGateResult(
            passed=True,
            is_task_level=False,
            stage=clean_stage,
            required_min_fidelity="",
            highest_fidelity=highest_fid,
            violations=[],
        )

    required_min = determine_min_fidelity(
        subtask, task=task, all_task_subtasks=all_task_subtasks
    )
    clean_report_status = str(report_status or "").strip().lower()

    if clean_stage == "report" and clean_report_status in ("blocked", "failed"):
        return AcceptanceGateResult(
            passed=True,
            is_task_level=True,
            stage=clean_stage,
            required_min_fidelity=required_min,
            highest_fidelity=highest_fid,
            violations=[],
        )

    violations: list[AcceptanceViolation] = []
    req_rank = FIDELITY_ORDER[required_min]
    sub_id = str(subtask.get("id") or "<subtask_id>").strip()

    # Rule (a): MISSING_TEST_CASES / INSUFFICIENT_FIDELITY
    qualifying_cases: list[tuple[str, dict[str, Any], bool]] = []
    if not cases:
        violations.append(
            AcceptanceViolation(
                code="MISSING_TEST_CASES",
                severity="P0",
                tc_id="",
                field="test_cases",
                message=f"任务级实盘验收缺少测试用例，最低真实度要求为 {required_min}",
                remediation=(
                    f"补充至少 1 条显式声明 fidelity >= {required_min} 且无核心链路 Mock 的实盘端到端测试用例"
                ),
            )
        )
    else:
        has_sufficient_fidelity = bool(
            highest_fid and FIDELITY_ORDER[highest_fid] >= req_rank
        )
        if not has_sufficient_fidelity:
            violations.append(
                AcceptanceViolation(
                    code="INSUFFICIENT_FIDELITY",
                    severity="P0",
                    tc_id="",
                    field="fidelity",
                    message=(
                        f"任务级实盘验收最低真实度要求为 {required_min}，"
                        f"当前用例最高真实度仅为 {highest_fid or '未声明'}"
                    ),
                    remediation=(
                        f"补充至少 1 条显式声明 fidelity >= {required_min} 的真实全链路用例；"
                        "严禁以 L0/L1 或空白 fidelity 冒充任务级实盘验收"
                    ),
                )
            )

    # Rule (b): FORBIDDEN_CORE_MOCK (test_cases[].mocks + report checks declaration card)
    for idx, tc in enumerate(cases, start=1):
        tc_id = str(tc.get("id") or f"TC-{idx:02d}").strip()
        mocks = _extract_mocks_list(tc.get("mocks") if "mocks" in tc else tc.get("stubs"))
        tc_has_forbidden_mock = False
        for m_entry in mocks:
            allowed, reason = classify_mock_entry(m_entry)
            if not allowed:
                tc_has_forbidden_mock = True
                violations.append(
                    AcceptanceViolation(
                        code="FORBIDDEN_CORE_MOCK",
                        severity="P0",
                        tc_id=tc_id,
                        field="mocks",
                        message=f"任务级实盘验收禁止核心链路 Mock/桩：{m_entry!r}（{reason}）",
                        remediation=(
                            "移除核心链路模拟/回环桩，改用真实二进制/真实进程/真实服务联调；"
                            "仅不可逆外部生产写副作用允许使用白名单隔离（如 external_write_isolation:staging_test_table）；"
                            f"若客观缺少实盘环境请改用 `herdr-fleet report {sub_id} --status blocked --summary \"缺失上下文：...\"` 上报"
                        ),
                    )
                )

        fid = _normalize_fidelity_value(tc.get("fidelity") or tc.get("level"))
        if fid and FIDELITY_ORDER[fid] >= req_rank:
            qualifying_cases.append((tc_id, tc, not tc_has_forbidden_mock))

    if clean_stage == "report":
        checks_mock_hits = _scan_checks_for_core_mocks(str(checks or ""))
        for label, excerpt in checks_mock_hits:
            violations.append(
                AcceptanceViolation(
                    code="FORBIDDEN_CORE_MOCK",
                    severity="P0",
                    tc_id="",
                    field="checks",
                    message=f"验收声明卡 checks 含禁用核心链路 Mock/绕过表述：{label}（片段：{excerpt!r}）",
                    remediation=(
                        "任务级实盘验收严禁用回环桩/假运行时/手写理想 JSON 替代真实全链路；"
                        "请切换真实进程与真实服务复测并保留实盘物证，或如实上报 blocked 说明环境缺口"
                    ),
                )
            )

    # Rule (c) & (d): report + done strict real-run enforcement
    if clean_stage == "report" and clean_report_status == "done":
        gap_in_checks = _scan_text_for_env_gap(str(checks or ""))
        gap_in_summary = _scan_text_for_env_gap(str(summary or ""))
        if gap_in_checks or gap_in_summary:
            hit_field = "checks" if gap_in_checks else "summary"
            hit_label, hit_excerpt = gap_in_checks or gap_in_summary  # type: ignore[misc]
            violations.append(
                AcceptanceViolation(
                    code="ENV_GAP_CANNOT_PASS",
                    severity="P0",
                    tc_id="",
                    field=hit_field,
                    message=(
                        f"任务级验收报告 {hit_field} 声明存在环境缺口/未实盘（{hit_label}: {hit_excerpt!r}），"
                        "严禁以 done 放行"
                    ),
                    remediation=(
                        f"任务级验收缺环境严禁标 done，请改用 `herdr-fleet report {sub_id} "
                        "--status blocked --summary \"缺失上下文：...\"` 上报"
                    ),
                )
            )

        if qualifying_cases:
            has_compliant_passing = False
            any_unpassing_flagged = False
            for tc_id, tc, is_mock_clean in qualifying_cases:
                tc_status = str(tc.get("status") or "").strip().lower()
                if tc_status == "passed":
                    tc_status = "pass"
                elif tc_status == "failed":
                    tc_status = "fail"

                if tc_status != "pass":
                    any_unpassing_flagged = True
                    violations.append(
                        AcceptanceViolation(
                            code="UNPASSING_REAL_RUN_EVIDENCE",
                            severity="P0",
                            tc_id=tc_id,
                            field="status",
                            message=(
                                f"达到最低真实度 {required_min} 的实盘用例状态为 {tc_status or '未执行'}，"
                                "未通过前严禁标记 done"
                            ),
                            remediation=(
                                f"在真实环境中跑通 {tc_id} 并将 status 更新为 pass 并附真实物证；"
                                f"若缺少必要实盘环境请改用 `herdr-fleet report {sub_id} --status blocked --summary \"缺失上下文：...\"`"
                            ),
                        )
                    )
                elif is_mock_clean:
                    has_compliant_passing = True

            if not has_compliant_passing and not any_unpassing_flagged:
                violations.append(
                    AcceptanceViolation(
                        code="UNPASSING_REAL_RUN_EVIDENCE",
                        severity="P0",
                        tc_id="",
                        field="test_cases",
                        message=(
                            f"缺少至少 1 条达到 {required_min}、无核心 Mock 且 status=pass 的合规实盘用例物证"
                        ),
                        remediation=(
                            f"移除禁用 Mock 并跑通至少 1 条 fidelity >= {required_min} 的实盘用例（status=pass），"
                            f"或改用 `herdr-fleet report {sub_id} --status blocked --summary \"缺失上下文：...\"`"
                        ),
                    )
                )

    return AcceptanceGateResult(
        passed=len(violations) == 0,
        is_task_level=True,
        stage=clean_stage,
        required_min_fidelity=required_min,
        highest_fidelity=highest_fid,
        violations=violations,
    )


def enforce_task_level_acceptance(
    *,
    subtask: dict[str, Any],
    test_cases: list[dict[str, Any]] | None,
    stage: str,
    task: dict[str, Any] | None = None,
    all_task_subtasks: list[dict[str, Any]] | None = None,
    checks: str = "",
    summary: str = "",
    report_status: str = "",
) -> AcceptanceGateResult:
    """Run validate_task_level_acceptance and raise AcceptanceGateError on failure."""
    result = validate_task_level_acceptance(
        subtask=subtask,
        test_cases=test_cases,
        stage=stage,
        task=task,
        all_task_subtasks=all_task_subtasks,
        checks=checks,
        summary=summary,
        report_status=report_status,
    )
    if not result.passed:
        raise AcceptanceGateError(result)
    return result


__all__ = [
    "FIDELITY_ORDER",
    "VALID_ACCEPTANCE_TIERS",
    "VALID_GATE_STAGES",
    "AcceptanceViolation",
    "AcceptanceGateResult",
    "AcceptanceGateError",
    "is_task_level_acceptance_subtask",
    "determine_min_fidelity",
    "classify_mock_entry",
    "validate_task_level_acceptance",
    "enforce_task_level_acceptance",
]
