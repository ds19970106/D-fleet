#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INSTALL_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

INSTALL_SKILLS=1
INSTALL_LAUNCHD=0
PRINT_HERDR_SNIPPET=0
HOST="127.0.0.1"
PORT="8765"

usage() {
  cat <<'EOF'
Usage: scripts/install.sh [OPTIONS]

Idempotent installer for herdr-fleet:
  - Checks Python >= 3.11, git, and herdr
  - Symlinks bin/herdr-fleet -> ~/.local/bin/herdr-fleet
  - Initializes ~/.config/herdr-fleet/config.toml from config/config.example.toml (never overwrites existing config)
  - Copies any bundled skills under skills/ (if present) to ~/.agents/skills/
  - Optionally installs and starts the macOS LaunchAgent Web dashboard
  - Optionally prints the rendered Herdr config snippet for ~/.config/herdr/config.toml
  - Runs `herdr-fleet init` and prints verification commands

Options:
  --no-skills             Skip copying Agent Skills into ~/.agents/skills/
  --install-launchd       (macOS) Render and load ~/Library/LaunchAgents/com.herdr-fleet.web.plist
  --host <HOST>           Bind host for LaunchAgent Web dashboard (default: 127.0.0.1)
  --port <PORT>           Bind port for LaunchAgent Web dashboard (default: 8765)
  --print-herdr-snippet   Print ~/.config/herdr/config.toml snippet with __HOME__ replaced by $HOME
  -h, --help              Show this help message and exit
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-skills)
      INSTALL_SKILLS=0
      shift
      ;;
    --install-launchd)
      INSTALL_LAUNCHD=1
      shift
      ;;
    --host)
      if [[ $# -lt 2 ]]; then
        echo "[error] --host requires a value" >&2
        exit 1
      fi
      HOST="$2"
      shift 2
      ;;
    --port)
      if [[ $# -lt 2 ]]; then
        echo "[error] --port requires a value" >&2
        exit 1
      fi
      PORT="$2"
      shift 2
      ;;
    --print-herdr-snippet)
      PRINT_HERDR_SNIPPET=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[error] Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if ! [[ "${PORT}" =~ ^[0-9]+$ ]] || (( PORT < 1 || PORT > 65535 )); then
  echo "[error] Invalid port: ${PORT} (expected integer 1-65535)" >&2
  exit 1
fi

log() {
  printf '[herdr-fleet] %s\n' "$*"
}

warn() {
  printf '[herdr-fleet][warn] %s\n' "$*" >&2
}

die() {
  printf '[herdr-fleet][error] %s\n' "$*" >&2
  exit 1
}

python_meets_min_version() {
  local py="$1"
  "${py}" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)' >/dev/null 2>&1
}

find_python311() {
  local cand resolved
  for cand in python3 python3.13 python3.12 python3.11 /opt/homebrew/bin/python3 /usr/local/bin/python3; do
    if command -v "${cand}" >/dev/null 2>&1; then
      resolved="$(command -v "${cand}")"
      if python_meets_min_version "${resolved}"; then
        printf '%s\n' "${resolved}"
        return 0
      fi
    fi
  done
  return 1
}

log "Install source: ${INSTALL_DIR}"

# 1. Dependency checks: Python >= 3.11, git, herdr
PYTHON_BIN="$(find_python311 || true)"
if [[ -z "${PYTHON_BIN}" ]]; then
  die "Python >= 3.11 is required (tomllib support). Install Python 3.11+ (e.g. 'brew install python@3.12') and retry."
fi
PY_VER="$("${PYTHON_BIN}" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}")')"
log "Found Python ${PY_VER}: ${PYTHON_BIN}"

if ! command -v git >/dev/null 2>&1; then
  die "git is required but was not found in PATH. Please install git and retry."
fi
log "Found git: $(command -v git)"

if command -v herdr >/dev/null 2>&1; then
  log "Found herdr: $(command -v herdr)"
else
  warn "herdr CLI not found in PATH. Continuing local installation so CLI, config, and skills are ready."
  warn "Install Herdr before dispatching agents (see https://herdr.dev) and ensure 'herdr' is in PATH."
fi

# 2. Symlink bin/herdr-fleet -> ~/.local/bin/herdr-fleet
LOCAL_BIN="${HOME}/.local/bin"
CLI_SRC="${INSTALL_DIR}/bin/herdr-fleet"
CLI_DST="${LOCAL_BIN}/herdr-fleet"

[[ -f "${CLI_SRC}" ]] || die "Missing executable entry point: ${CLI_SRC}"
chmod +x "${CLI_SRC}"
mkdir -p "${LOCAL_BIN}"
ln -sfn "${CLI_SRC}" "${CLI_DST}"
log "Linked ${CLI_DST} -> ${CLI_SRC}"

case ":${PATH}:" in
  *":${LOCAL_BIN}:"*)
    ;;
  *)
    warn "${LOCAL_BIN} is not in your current PATH."
    warn "Add this line to your shell profile (~/.zshrc or ~/.bashrc):"
    warn "  export PATH=\"\$HOME/.local/bin:\$PATH\""
    ;;
esac

# 3. Bootstrap ~/.config/herdr-fleet/config.toml (never overwrite existing file)
CONFIG_DIR="${HOME}/.config/herdr-fleet"
CONFIG_FILE="${CONFIG_DIR}/config.toml"
CONFIG_EXAMPLE="${INSTALL_DIR}/config/config.example.toml"

[[ -f "${CONFIG_EXAMPLE}" ]] || die "Missing config template: ${CONFIG_EXAMPLE}"
mkdir -p "${CONFIG_DIR}"
if [[ -f "${CONFIG_FILE}" ]]; then
  log "Keeping existing config (not overwritten): ${CONFIG_FILE}"
else
  cp "${CONFIG_EXAMPLE}" "${CONFIG_FILE}"
  log "Created config from template: ${CONFIG_FILE}"
  log "Edit ${CONFIG_FILE} to point [repos.*] and [profiles.*] at your local repositories and models."
fi

# 4. Install any bundled Agent Skills under skills/ into ~/.agents/skills/ unless --no-skills
if [[ "${INSTALL_SKILLS}" -eq 1 && -d "${INSTALL_DIR}/skills" ]]; then
  SKILLS_DST_ROOT="${HOME}/.agents/skills"
  mkdir -p "${SKILLS_DST_ROOT}"
  for src_dir in "${INSTALL_DIR}"/skills/*; do
    [[ -d "${src_dir}" && -f "${src_dir}/SKILL.md" ]] || continue
    skill_name="$(basename "${src_dir}")"
    dst_dir="${SKILLS_DST_ROOT}/${skill_name}"
    mkdir -p "${dst_dir}"
    cp -R "${src_dir}/." "${dst_dir}/"
    log "Installed skill '${skill_name}' -> ${dst_dir}"
  done
elif [[ "${INSTALL_SKILLS}" -eq 0 ]]; then
  log "Skipping Agent Skills installation (--no-skills)."
fi

# 5. Optional macOS LaunchAgent for the Web dashboard
if [[ "${INSTALL_LAUNCHD}" -eq 1 ]]; then
  if [[ "$(uname -s)" != "Darwin" ]]; then
    warn "--install-launchd is only supported on macOS; skipping LaunchAgent setup."
    warn "You can run the Web dashboard directly via: ${CLI_DST} web --host ${HOST} --port ${PORT}"
  else
    PLIST_TEMPLATE="${INSTALL_DIR}/launchd/com.herdr-fleet.web.plist.example"
    LAUNCH_AGENTS_DIR="${HOME}/Library/LaunchAgents"
    PLIST_DST="${LAUNCH_AGENTS_DIR}/com.herdr-fleet.web.plist"
    STATE_DIR="${HOME}/.local/state/herdr-fleet"

    [[ -f "${PLIST_TEMPLATE}" ]] || die "Missing LaunchAgent template: ${PLIST_TEMPLATE}"
    mkdir -p "${LAUNCH_AGENTS_DIR}" "${STATE_DIR}"

    "${PYTHON_BIN}" - "${PLIST_TEMPLATE}" "${PLIST_DST}" "${PYTHON_BIN}" "${INSTALL_DIR}" "${HOME}" "${HOST}" "${PORT}" <<'PY'
import sys
from pathlib import Path

src, dst, py_bin, install_dir, home_dir, host, port = sys.argv[1:8]
content = Path(src).read_text(encoding="utf-8")
replacements = {
    "__PYTHON__": py_bin,
    "__INSTALL_DIR__": install_dir,
    "__HOME__": home_dir,
    "__HOST__": host,
    "__PORT__": port,
}
for token, value in replacements.items():
    content = content.replace(token, value)
Path(dst).write_text(content, encoding="utf-8")
PY

    if command -v plutil >/dev/null 2>&1; then
      plutil -lint "${PLIST_DST}" >/dev/null
    fi

    UID_NUM="$(id -u)"
    launchctl bootout "gui/${UID_NUM}/com.herdr-fleet.web" >/dev/null 2>&1 \
      || launchctl bootout "gui/${UID_NUM}" "${PLIST_DST}" >/dev/null 2>&1 \
      || true
    launchctl bootstrap "gui/${UID_NUM}" "${PLIST_DST}"
    launchctl kickstart -k "gui/${UID_NUM}/com.herdr-fleet.web" >/dev/null 2>&1 || true
    log "Loaded LaunchAgent com.herdr-fleet.web -> http://${HOST}:${PORT}"
  fi
fi

# 6. Optional Herdr config snippet output
if [[ "${PRINT_HERDR_SNIPPET}" -eq 1 ]]; then
  SNIPPET_TEMPLATE="${INSTALL_DIR}/config/herdr.config.snippet.toml"
  [[ -f "${SNIPPET_TEMPLATE}" ]] || die "Missing Herdr config snippet: ${SNIPPET_TEMPLATE}"
  printf '\n# --- BEGIN ~/.config/herdr/config.toml snippet ---\n'
  "${PYTHON_BIN}" - "${SNIPPET_TEMPLATE}" "${HOME}" <<'PY'
import sys
from pathlib import Path

src, home_dir = sys.argv[1:3]
content = Path(src).read_text(encoding="utf-8").replace("__HOME__", home_dir)
sys.stdout.write(content)
if not content.endswith("\n"):
    sys.stdout.write("\n")
PY
  printf '# --- END ~/.config/herdr/config.toml snippet ---\n\n'
fi

# 7. Initialize SQLite state DB and config paths
if command -v python3 >/dev/null 2>&1 && python_meets_min_version "$(command -v python3)"; then
  "${CLI_DST}" init
else
  warn "Default 'python3' in PATH is older than 3.11; running init via ${PYTHON_BIN}."
  "${PYTHON_BIN}" "${CLI_DST}" init
fi

# 8. Print follow-up verification commands
cat <<EOF

Installation complete. Next verification steps:
  1. Check configured repos & profiles:
       herdr-fleet repos
       herdr-fleet profiles
       herdr-fleet resources
       herdr-fleet status
  2. Integrate with Herdr (~/.config/herdr/config.toml):
       ${INSTALL_DIR}/scripts/install.sh --print-herdr-snippet
     Merge the snippet into ~/.config/herdr/config.toml and reload Herdr (prefix+shift+r).
  3. Open the Web dashboard:
EOF

if [[ "${INSTALL_LAUNCHD}" -eq 1 && "$(uname -s)" == "Darwin" ]]; then
  printf '       http://%s:%s (managed by LaunchAgent com.herdr-fleet.web)\n' "${HOST}" "${PORT}"
else
  printf '       herdr-fleet web --host %s --port %s\n' "${HOST}" "${PORT}"
  printf '     (Or re-run with --install-launchd on macOS to run it in the background.)\n'
fi
