#!/usr/bin/env bash
set -euo pipefail

# Sync upstream spacering-net/codeg into local main, run fork preservation gates,
# push main to origin, rebuild unsigned macOS app locally, and install to /Applications/codeg.app.
# Requires no GitHub Actions.

UPSTREAM_REPO="spacering-net/codeg"
UPSTREAM_URL="https://github.com/${UPSTREAM_REPO}.git"
FORK_REPO="xyz1hang/codeg"
FORK_UPDATER_ENDPOINT="https://github.com/${FORK_REPO}/releases/latest/download/latest.json"
FORK_UPDATER_PUBKEY="dW50cnVzdGVkIGNvbW1lbnQ6IG1pbmlzaWduIHB1YmxpYyBrZXk6IERFNzgyN0U5Q0YxQTgzRDYKUldUV2d4clA2U2Q0M3FJc1RLQ2JhdFZoSlNOa2xqQkZ5K29wM3liV1FQRjZSUGxQN0Q0eklkeHkK"
APP_INSTALL_PATH="/Applications/codeg.app"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

TARGET_TAG=""
USE_UPSTREAM_MAIN=false
FORCE_BUILD=false
DO_PUSH=true
DO_INSTALL=true
DO_RESTART=false
SKIP_TESTS=false
CHECK_ONLY=false

usage() {
  cat <<'EOF'
Usage: scripts/fork-sync-local.sh [options]

Merges the latest stable release from upstream (spacering-net/codeg) into local main,
runs fork preservation gates (invariants, Vitest, Rust tests), pushes main to origin,
rebuilds the macOS arm64 app locally as <version>+local.<sha>, and installs to /Applications/codeg.app.

Options:
  --tag <vX.Y.Z>    Merge a specific upstream release tag instead of latest stable
  --upstream-main   Merge upstream/main directly instead of a release tag
  --force-build     Rebuild and reinstall even if already merged and installed
  --check-only      Report whether a merge or rebuild is needed without modifying anything
  --no-push         Do not push merged main to origin
  --no-install      Build app bundle without replacing /Applications/codeg.app
  --restart         Quit and relaunch /Applications/codeg.app after install
  --skip-tests      Skip Vitest and Rust fork test gates (not recommended)
  -h, --help        Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --tag)
      [[ $# -ge 2 ]] || { echo "ERROR: --tag requires a value" >&2; exit 2; }
      TARGET_TAG="$2"
      shift 2
      ;;
    --upstream-main)
      USE_UPSTREAM_MAIN=true
      shift
      ;;
    --force-build)
      FORCE_BUILD=true
      shift
      ;;
    --check-only)
      CHECK_ONLY=true
      shift
      ;;
    --no-push)
      DO_PUSH=false
      shift
      ;;
    --no-install)
      DO_INSTALL=false
      shift
      ;;
    --restart)
      DO_RESTART=true
      shift
      ;;
    --skip-tests)
      SKIP_TESTS=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

# Ensure local toolchains are on PATH even in non-interactive shells (e.g. launchd).
if [[ -f "${HOME}/.cargo/env" ]]; then
  # shellcheck disable=SC1091
  source "${HOME}/.cargo/env"
fi
export PATH="${HOME}/.cargo/bin:${HOME}/Library/pnpm:/opt/homebrew/bin:/usr/local/bin:${PATH}"
if ! command -v node >/dev/null 2>&1 && [[ -d "${HOME}/.nvm/versions/node" ]]; then
  NVM_BIN="$(find "${HOME}/.nvm/versions/node" -maxdepth 2 -type d -name bin 2>/dev/null | sort -V | tail -n 1 || true)"
  if [[ -n "${NVM_BIN}" ]]; then
    export PATH="${NVM_BIN}:${PATH}"
  fi
fi

for cmd in git jq node pnpm cargo rustc ditto; do
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "FATAL: required command '${cmd}' not found in PATH (${PATH})" >&2
    exit 1
  fi
done

cd "${REPO_ROOT}"

CURRENT_BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [[ "${CURRENT_BRANCH}" != "main" ]]; then
  echo "FATAL: expected branch 'main', currently on '${CURRENT_BRANCH}'" >&2
  exit 1
fi

if [[ -n "$(git status --porcelain)" ]]; then
  echo "FATAL: working tree is not clean; commit or stash local changes first." >&2
  git status --short >&2
  exit 1
fi

# Ensure upstream remote points to official codeg repo.
if git remote get-url upstream >/dev/null 2>&1; then
  git remote set-url upstream "${UPSTREAM_URL}"
else
  git remote add upstream "${UPSTREAM_URL}"
fi

# Keep local main fast-forwarded with origin/main before merging upstream.
echo "==> Fetching origin/main"
git fetch origin main
if ! git merge-base --is-ancestor origin/main HEAD; then
  if [[ "${CHECK_ONLY}" == "true" ]]; then
    echo "NOTE: origin/main has commits not yet pulled into local main."
  else
    echo "==> Fast-forwarding local main from origin/main"
    git merge --ff-only origin/main
  fi
fi

# Resolve upstream target ref.
if [[ "${USE_UPSTREAM_MAIN}" == "true" ]]; then
  echo "==> Fetching upstream/main"
  git fetch upstream main
  TARGET_REF="upstream/main"
  TARGET_LABEL="upstream/main ($(git rev-parse --short=9 upstream/main))"
else
  if [[ -z "${TARGET_TAG}" ]]; then
    if command -v gh >/dev/null 2>&1; then
      TARGET_TAG="$(gh api "repos/${UPSTREAM_REPO}/releases/latest" --jq .tag_name)"
    else
      TARGET_TAG="$(curl -fsSL "https://api.github.com/repos/${UPSTREAM_REPO}/releases/latest" | jq -r .tag_name)"
    fi
  fi
  if [[ -z "${TARGET_TAG}" || "${TARGET_TAG}" == "null" ]]; then
    echo "FATAL: could not resolve latest stable upstream release tag" >&2
    exit 1
  fi
  echo "==> Fetching upstream tag ${TARGET_TAG}"
  git fetch --no-tags upstream "refs/tags/${TARGET_TAG}:refs/tags/${TARGET_TAG}"
  TARGET_REF="refs/tags/${TARGET_TAG}"
  TARGET_LABEL="${TARGET_TAG}"
fi

NEEDS_MERGE=true
if git merge-base --is-ancestor "${TARGET_REF}^{commit}" HEAD; then
  NEEDS_MERGE=false
fi

CURRENT_VERSION="$(jq -r '.version' src-tauri/tauri.conf.json)"
CURRENT_SHORT_SHA="$(git rev-parse --short=9 HEAD)"
EXPECTED_CURRENT_APP="${CURRENT_VERSION}+local.${CURRENT_SHORT_SHA}"
INSTALLED_APP_VERSION=""
if [[ -f "${APP_INSTALL_PATH}/Contents/Info.plist" ]]; then
  INSTALLED_APP_VERSION="$(defaults read "${APP_INSTALL_PATH}/Contents/Info.plist" CFBundleShortVersionString 2>/dev/null || true)"
fi

if [[ "${CHECK_ONLY}" == "true" ]]; then
  echo "Target upstream: ${TARGET_LABEL}"
  echo "Needs merge:     ${NEEDS_MERGE}"
  echo "Local HEAD:      ${CURRENT_SHORT_SHA} (version ${CURRENT_VERSION})"
  echo "Installed app:   ${INSTALLED_APP_VERSION:-<not installed>}"
  if [[ "${NEEDS_MERGE}" == "false" && "${INSTALLED_APP_VERSION}" == "${EXPECTED_CURRENT_APP}" ]]; then
    echo "Status:          UP TO DATE"
  else
    echo "Status:          UPDATE AVAILABLE"
  fi
  exit 0
fi

if [[ "${NEEDS_MERGE}" == "false" && "${INSTALLED_APP_VERSION}" == "${EXPECTED_CURRENT_APP}" && "${FORCE_BUILD}" == "false" ]]; then
  echo "Already up to date: ${TARGET_LABEL} is merged and ${APP_INSTALL_PATH} is ${INSTALLED_APP_VERSION}."
  exit 0
fi

PRE_MERGE_SHA="$(git rev-parse HEAD)"
DID_MERGE=false
GATES_PASSED=false

rollback_if_needed() {
  local exit_code=$?
  if [[ "${exit_code}" -ne 0 && "${DID_MERGE}" == "true" && "${GATES_PASSED}" == "false" ]]; then
    echo "ERROR: Gate failed after merging ${TARGET_LABEL}; rolling back main to ${PRE_MERGE_SHA}" >&2
    git reset --hard "${PRE_MERGE_SHA}" >/dev/null 2>&1 || true
  fi
  exit "${exit_code}"
}
trap rollback_if_needed EXIT

if [[ "${NEEDS_MERGE}" == "true" ]]; then
  echo "==> Merging ${TARGET_LABEL} into main (abort on conflict)"
  if ! git merge --no-edit "${TARGET_REF}"; then
    echo "FATAL: Merge conflict while merging ${TARGET_LABEL} into main; aborting to preserve fork features." >&2
    git status --short >&2
    git merge --abort || true
    exit 1
  fi
  DID_MERGE=true
  echo "Merged ${TARGET_LABEL} cleanly into main ($(git rev-parse --short=9 HEAD))."
else
  echo "==> ${TARGET_LABEL} is already merged into main ($(git rev-parse --short=9 HEAD)); proceeding to verify & rebuild."
fi

echo "==> Verifying fork preservation invariants"
ACTUAL_VERSION="$(jq -r '.version' src-tauri/tauri.conf.json)"
if [[ "${USE_UPSTREAM_MAIN}" == "false" ]]; then
  EXPECTED_VERSION="${TARGET_TAG#v}"
  if [[ "${ACTUAL_VERSION}" != "${EXPECTED_VERSION}" ]]; then
    echo "FATAL: tauri.conf.json version (${ACTUAL_VERSION}) does not match upstream tag ${TARGET_TAG}" >&2
    exit 1
  fi
fi

if ! jq -e --arg ep "${FORK_UPDATER_ENDPOINT}" '.plugins.updater.endpoints | index($ep) != null' src-tauri/tauri.conf.json >/dev/null; then
  echo "FATAL: tauri.conf.json updater.endpoints no longer points to ${FORK_UPDATER_ENDPOINT}" >&2
  exit 1
fi

ACTUAL_PUBKEY="$(jq -r '.plugins.updater.pubkey' src-tauri/tauri.conf.json)"
if [[ "${ACTUAL_PUBKEY}" != "${FORK_UPDATER_PUBKEY}" ]]; then
  echo "FATAL: tauri.conf.json updater.pubkey drifted from fork signing pubkey" >&2
  exit 1
fi

for required in \
  src-tauri/crates/codeg-acp/src/usage_limits/service.rs \
  src/components/usage-limits/status-bar-summary.test.tsx \
  src/components/usage-limits/usage-limits-panel.test.tsx \
  src/components/ai-elements/session-link-opener.ts \
  src/components/workspace/workspace-session-link-provider.test.tsx; do
  if [[ ! -f "${required}" ]]; then
    echo "FATAL: Fork file missing after merge: ${required}" >&2
    exit 1
  fi
done
echo "Fork preservation invariants verified (version=${ACTUAL_VERSION})."

echo "==> Syncing frontend dependencies (pnpm install --frozen-lockfile)"
pnpm install --frozen-lockfile

if [[ "${SKIP_TESTS}" == "false" ]]; then
  echo "==> Running fork Vitest gates"
  # Node 26 breaks jsdom localStorage unless --no-experimental-webstorage is set.
  NODE_OPTIONS="--no-experimental-webstorage" ./node_modules/.bin/vitest run \
    src/components/usage-limits/status-bar-summary.test.tsx \
    src/components/usage-limits/usage-limits-panel.test.tsx \
    src/components/workspace/workspace-session-link-provider.test.tsx

  echo "==> Running fork Rust gates (codeg-acp, codeg-protocol, codeg-mcp, cli_run)"
  (
    cd src-tauri
    INSTA_UPDATE=no cargo test -p codeg-acp --features codeg-acp/test-utils usage_limits
    INSTA_UPDATE=no cargo test -p codeg-acp --features codeg-acp/test-utils acp::question
    INSTA_UPDATE=no cargo test -p codeg-acp --features codeg-acp/test-utils acp::cursor_ext
    INSTA_UPDATE=no cargo test -p codeg-protocol acp::question
    INSTA_UPDATE=no cargo test -p codeg-mcp
    INSTA_UPDATE=no cargo test -p codeg --features codeg/test-utils cli_run
  )
else
  echo "==> Skipping fork tests (--skip-tests)"
fi

GATES_PASSED=true

if [[ "${DO_PUSH}" == "true" ]]; then
  AHEAD_COUNT="$(git rev-list --count origin/main..HEAD)"
  if [[ "${AHEAD_COUNT}" -gt 0 ]]; then
    echo "==> Pushing ${AHEAD_COUNT} commit(s) to origin main"
    git push origin main
  else
    echo "==> origin/main is already up to date"
  fi
fi

FINAL_SHORT_SHA="$(git rev-parse --short=9 HEAD)"
LOCAL_VERSION="${ACTUAL_VERSION}+local.${FINAL_SHORT_SHA}"

echo "==> Building unsigned macOS app bundle (${LOCAL_VERSION})"
NODE_OPTIONS="--max-old-space-size=4096" pnpm tauri build \
  --bundles app \
  --config "{\"version\":\"${LOCAL_VERSION}\",\"bundle\":{\"createUpdaterArtifacts\":false}}"

BUILT_APP="${REPO_ROOT}/src-tauri/target/release/bundle/macos/codeg.app"
if [[ ! -d "${BUILT_APP}" ]]; then
  echo "FATAL: expected built bundle at ${BUILT_APP}" >&2
  exit 1
fi

BUILT_VERSION="$(defaults read "${BUILT_APP}/Contents/Info.plist" CFBundleShortVersionString)"
if [[ "${BUILT_VERSION}" != "${LOCAL_VERSION}" ]]; then
  echo "FATAL: built app version (${BUILT_VERSION}) != expected (${LOCAL_VERSION})" >&2
  exit 1
fi
echo "Built verified bundle: ${BUILT_APP} (${BUILT_VERSION})"

if [[ "${DO_INSTALL}" == "true" ]]; then
  echo "==> Installing to ${APP_INSTALL_PATH}"
  STAGING_APP="/Applications/.codeg.app.staging.$$"
  PREV_APP="/Applications/.codeg.app.prev.$$"
  rm -rf "${STAGING_APP}" "${PREV_APP}"
  ditto "${BUILT_APP}" "${STAGING_APP}"

  if [[ -d "${APP_INSTALL_PATH}" ]]; then
    mv "${APP_INSTALL_PATH}" "${PREV_APP}"
  fi
  if mv "${STAGING_APP}" "${APP_INSTALL_PATH}"; then
    rm -rf "${PREV_APP}"
  else
    if [[ -d "${PREV_APP}" ]]; then
      mv "${PREV_APP}" "${APP_INSTALL_PATH}" || true
    fi
    rm -rf "${STAGING_APP}"
    echo "FATAL: failed to swap ${APP_INSTALL_PATH}" >&2
    exit 1
  fi

  FINAL_INSTALLED="$(defaults read "${APP_INSTALL_PATH}/Contents/Info.plist" CFBundleShortVersionString)"
  echo "Installed ${FINAL_INSTALLED} to ${APP_INSTALL_PATH}."

  if [[ "${DO_RESTART}" == "true" ]]; then
    echo "==> Restarting codeg.app"
    osascript -e 'tell application "codeg" to quit' >/dev/null 2>&1 || true
    sleep 2
    open -a "${APP_INSTALL_PATH}"
  elif pgrep -f "${APP_INSTALL_PATH}/Contents/MacOS/codeg" >/dev/null 2>&1; then
    echo "NOTE: codeg.app is currently running; restart it to load ${FINAL_INSTALLED}."
  fi
fi

echo "==> Done: ${TARGET_LABEL} -> ${LOCAL_VERSION}"
