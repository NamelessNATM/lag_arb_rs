use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::Duration;

const STARTUP_DELAY: Duration = Duration::from_secs(1);

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn run_release_build() -> std::io::Result<ExitStatus> {
    Command::new("cargo")
        .current_dir(repo_root())
        .args(["build", "--release"])
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
}

fn release_bin(name: &str) -> PathBuf {
    repo_root().join("target").join("release").join(name)
}

struct BotGuard {
    child: Option<Child>,
}

impl BotGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(|c| c.id())
    }

    fn kill_and_wait(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for BotGuard {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();

    println!("[Launcher] Building release binaries...");
    match run_release_build() {
        Ok(status) if status.success() => {
            println!("[Launcher] Build complete.");
        }
        Ok(status) => {
            eprintln!("[Launcher] Build failed (status={status}).");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("[Launcher] Build failed (error={e}).");
            std::process::exit(1);
        }
    }

    let bot_path = release_bin("bot");
    let tui_path = release_bin("tui");

    println!("[Launcher] Starting Bot with args: {:?}", args);
    let bot_child = match Command::new(&bot_path)
        .current_dir(repo_root())
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!(
                "[Launcher] Failed to start Bot at {}: {e}",
                bot_path.display()
            );
            std::process::exit(1);
        }
    };

    let mut bot = BotGuard::new(bot_child);
    if let Some(pid) = bot.pid() {
        println!("[Launcher] Bot started (pid={pid}).");
    }

    thread::sleep(STARTUP_DELAY);

    println!("[Launcher] Starting TUI...");
    let tui_status = Command::new(&tui_path)
        .current_dir(repo_root())
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status();

    match tui_status {
        Ok(status) => {
            println!("[Launcher] TUI exited (status={status}).");
        }
        Err(e) => {
            eprintln!(
                "[Launcher] Failed to start TUI at {}: {e}",
                tui_path.display()
            );
        }
    }

    println!("[Launcher] Shutting down Bot...");
    bot.kill_and_wait();
    println!("[Launcher] Bot shut down.");
}

