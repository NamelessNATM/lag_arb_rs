use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::Duration;
use std::{fs, io};
use std::io::IsTerminal;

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
    let bot_child = match Command::new(&bot_path)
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

