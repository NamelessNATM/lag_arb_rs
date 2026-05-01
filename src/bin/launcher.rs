use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::thread;
use std::{fs, io};
use std::io::{IsTerminal, Write};

use tokio::process::Command;
use tokio::time::{sleep, Duration};

const STARTUP_DELAY: Duration = Duration::from_secs(1);

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn ensure_logs_dir() -> io::Result<PathBuf> {
    let dir = repo_root().join("state").join("logs");
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn run_release_build() -> std::io::Result<ExitStatus> {
    std::process::Command::new("cargo")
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

    fn wait(&mut self) -> io::Result<Option<ExitStatus>> {
        match self.child.as_mut() {
            Some(c) => c.wait().map(Some),
            None => Ok(None),
        }
    }
}

impl Drop for BotGuard {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

async fn redeem_watcher_loop() {
    const POLL_INTERVAL: Duration = Duration::from_secs(2);
    let queue_path = repo_root().join("state/redeem_queue.txt");
    let inject_path = repo_root().join("state/launcher_inject.txt");

    loop {
        sleep(POLL_INTERVAL).await;

        let contents = match fs::read_to_string(&queue_path) {
            Ok(c) if !c.trim().is_empty() => c,
            _ => continue,
        };

        let _ = fs::write(&queue_path, b"");

        for line in contents.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            let mut parts = line.splitn(2, ',');
            let condition_id = match parts.next() {
                Some(id) if !id.is_empty() => id.to_string(),
                _ => continue,
            };
            let neg_risk = parts.next().map(|s| s.trim() == "true").unwrap_or(false);

            let _ = fs::create_dir_all(repo_root().join("state"));

            inject_event(&inject_path, "[REDEEMER] Checking pUSD balance before redeem...");
            let pre_balance = run_check_pusd_balance().await;
            for bal_line in pre_balance.lines() {
                if !bal_line.trim().is_empty() {
                    inject_event(&inject_path, &format!("[BALANCE] {}", bal_line.trim()));
                }
            }

            inject_event(
                &inject_path,
                &format!("[REDEEMER] Launching redeemer for condition_id={}", condition_id),
            );
            let mut args = vec!["--condition-id".to_string(), condition_id.clone()];
            if neg_risk {
                args.push("--neg-risk".to_string());
            }
            inject_event(&inject_path, &format!("[REDEEMER] Signing and submitting on-chain..."));
            match Command::new(repo_root().join("target/release/redeemer"))
                .current_dir(repo_root())
                .args(&args)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
            {
                Ok(status) if status.success() => {
                    inject_event(
                        &inject_path,
                        &format!("[REDEEMER] STATE_CONFIRMED for {}", condition_id),
                    );
                }
                Ok(status) => {
                    inject_event(
                        &inject_path,
                        &format!(
                            "[REDEEMER] Non-zero exit {:?} for {}",
                            status.code(),
                            condition_id
                        ),
                    );
                }
                Err(e) => {
                    inject_event(
                        &inject_path,
                        &format!("[REDEEMER] Failed to spawn redeemer: {}", e),
                    );
                }
            }

            inject_event(&inject_path, "[REDEEMER] Checking pUSD balance after redeem...");
            let post_balance = run_check_pusd_balance().await;
            for bal_line in post_balance.lines() {
                if !bal_line.trim().is_empty() {
                    inject_event(&inject_path, &format!("[BALANCE+] {}", bal_line.trim()));
                }
            }
        }
    }
}

async fn run_check_pusd_balance() -> String {
    match Command::new(repo_root().join("target/release/check_pusd_balance"))
        .current_dir(repo_root())
        .output()
        .await
    {
        Ok(out) => String::from_utf8_lossy(&out.stdout).to_string(),
        Err(e) => format!("(check_pusd_balance error: {})", e),
    }
}

fn inject_event(inject_path: &Path, msg: &str) {
    if let Ok(mut f) = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(inject_path)
    {
        let _ = writeln!(f, "{}", msg);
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

    for bin in &["bot", "tui", "redeemer", "check_pusd_balance"] {
        let p = repo_root().join("target/release").join(bin);
        if !p.exists() {
            eprintln!("[launcher] ERROR: required binary not found: {}", p.display());
            std::process::exit(1);
        }
    }

    let _ = fs::create_dir_all(repo_root().join("state"));

    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");

    let bot_path = release_bin("bot");
    let tui_path = release_bin("tui");

    println!("[Launcher] Starting Bot with args: {:?}", args);
    let log_dir = ensure_logs_dir().unwrap_or_else(|e| {
        eprintln!("[Launcher] WARN: could not create state/logs (error={e}); bot output will be silenced.");
        repo_root().join("state").join("logs")
    });
    let bot_log_path = log_dir.join("bot.out.log");
    let bot_log_res = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&bot_log_path);
    let (bot_stdout, bot_stderr) = match bot_log_res {
        Ok(f) => {
            let out = f.try_clone().ok().map(Stdio::from).unwrap_or_else(|| Stdio::null());
            let err = Stdio::from(f);
            (out, err)
        }
        Err(e) => {
            eprintln!(
                "[Launcher] WARN: could not open {} (error={e}); bot output will be silenced.",
                bot_log_path.display()
            );
            (Stdio::null(), Stdio::null())
        }
    };
    let bot_child = match std::process::Command::new(&bot_path)
        .current_dir(repo_root())
        .args(&args)
        .stdin(Stdio::null())
        .stdout(bot_stdout)
        .stderr(bot_stderr)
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
        println!("[Launcher] Bot started (pid={pid}). Output: {}", bot_log_path.display());
    }

    rt.spawn(async move {
        redeem_watcher_loop().await;
    });

    thread::sleep(STARTUP_DELAY);

    let has_tty = io::stdin().is_terminal() && io::stdout().is_terminal();
    if !has_tty {
        eprintln!(
            "[Launcher] No interactive TTY detected; skipping TUI.\n\
           Tip: if you started this from a detached `tmux` session, attach first, then run the launcher in a pane.\n\
           Bot output is being written to: {}",
            bot_log_path.display()
        );
        let _ = bot.wait();
        return;
    }

    println!("[Launcher] Starting TUI...");
    let tui_status = std::process::Command::new(&tui_path)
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
