#!/bin/sh
# Build modelgate from this checkout and install the `modelgate` command.
#   ./install.sh              install, or upgrade with an incremental build
#   ./install.sh --reinstall  rebuild from a clean build directory
# A running background gateway is restarted on the new binary; if that fails,
# the previous binary is restored and started again.
set -eu
umask 077

repository=$(CDPATH= cd "$(dirname "$0")" && pwd -P)
install_dir=${MODELGATE_INSTALL_DIR:-"$HOME/.local/bin"}
clean_build=
case "${1:-}" in
    '') ;;
    --reinstall) clean_build=1 ;;
    -h|--help) sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Usage: ./install.sh [--reinstall]" >&2; exit 2 ;;
esac

if ! command -v cargo >/dev/null 2>&1; then
    echo "cargo is required. Install Rust from https://rustup.rs and rerun ./install.sh." >&2
    exit 1
fi

mkdir -p "$install_dir"
# 同一时刻只允许一个安装；中途退出或被中断时清掉临时文件和锁。
lock="$install_dir/.modelgate.install.lock"
if ! mkdir "$lock" 2>/dev/null; then
    echo "Another install is running (remove $lock if it is stale)." >&2
    exit 1
fi
staged="$install_dir/.modelgate.new.$$"
previous="$install_dir/.modelgate.previous"
cleanup() {
    rm -f "$staged"
    rmdir "$lock" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

cd "$repository"
if [ -n "$clean_build" ]; then
    cargo clean --release
fi
echo "Building modelgate (release)…"
# 从 cargo 的 JSON 输出里取二进制的真实路径，不猜 target 目录（它可能被全局配置改到别处）。
built=$(cargo build --release --locked --message-format=json-render-diagnostics |
    sed -n 's/.*"executable":"\([^"]*\/modelgate\)".*/\1/p' | tail -n 1)
if [ -z "$built" ] || [ ! -x "$built" ]; then
    echo "cargo did not report the modelgate binary." >&2
    exit 1
fi

target="$install_dir/modelgate"
cp "$built" "$staged"
chmod 755 "$staged"
if ! "$staged" --version >/dev/null; then
    rm -f "$staged"
    echo "The new binary does not run; nothing was installed." >&2
    exit 1
fi

was_running=
if [ -x "$target" ]; then
    if "$target" status 2>/dev/null | grep -q ' PID '; then
        was_running=1
    fi
    rm -f "$previous"
    ln "$target" "$previous" 2>/dev/null || cp -p "$target" "$previous"
fi
mv -f "$staged" "$target"
echo "Installed $("$target" --version) at $target"

if [ -n "$was_running" ]; then
    echo "Restarting the background gateway on the new binary…"
    if ! "$target" restart; then
        # 换回旧二进制：若旧网关还在跑（重启在停止前就失败），start 只会报告它仍在运行。
        if [ -f "$previous" ]; then
            echo "Restart failed; restoring the previous binary." >&2
            mv -f "$previous" "$target"
            "$target" start || echo "The previous gateway did not start either; see modelgate status." >&2
        fi
        exit 1
    fi
fi
rm -f "$previous"

case ":$PATH:" in
    *":$install_dir:"*) ;;
    *) echo "Add $install_dir to PATH to run modelgate directly, for example:
  echo 'export PATH=\"$install_dir:\$PATH\"' >> ~/.zshrc" ;;
esac
if [ -z "$was_running" ]; then
    echo "Next: modelgate start   (signs in to Codex in the browser if needed)"
fi
