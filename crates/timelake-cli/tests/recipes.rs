//! Runs the commands of the recipe pages (`dashboard/app/(site)/docs/recipes`) and compares what they print with the
//! page. A page is one session, in an empty folder:
//!
//! - ` ```bash ` blocks run as they are. Their output isn't on the page.
//! - ` ```console ` blocks have commands after `$ `, whose further lines are indented, each with its output below.
//! - Any other block is only shown, such as the commands of another program (` ```sh `).

#![cfg(unix)]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs, iter};

/// A line between the outputs of two steps.
const END: &str = "=== end of step";

/// Something to run, and what the page says that it prints.
#[derive(Debug, PartialEq, Eq)]
struct Step {
    commands: String,
    output: Option<String>,
}

/// The steps on `page`.
fn steps(page: &str) -> Vec<Step> {
    let mut steps = vec![];
    let mut lines = page.lines();
    while let Some(line) = lines.next() {
        let Some(language) = line.strip_prefix("```") else { continue };
        let block: Vec<&str> = lines.by_ref().take_while(|line| *line != "```").collect();
        match language {
            "bash" => steps.push(Step { commands: block.join("\n"), output: None }),
            "console" => steps.extend(console(&block)),
            _ => {}
        }
    }
    steps
}

/// The commands of a console block, each with its output.
fn console(block: &[&str]) -> Vec<Step> {
    let mut steps: Vec<Step> = vec![];
    let mut in_command = false;
    for line in block {
        if let Some(command) = line.strip_prefix("$ ") {
            steps.push(Step { commands: command.to_owned(), output: Some(String::new()) });
            in_command = true;
            continue;
        }
        let step = steps.last_mut().expect("a console block begins with a command");
        in_command = in_command && line.starts_with("  ");
        let text = if in_command { &mut step.commands } else { step.output.as_mut().unwrap() };
        write!(text, "\n{line}").unwrap();
    }
    steps
}

/// Runs `steps` one after the other in one shell, and returns what each one prints.
fn run(steps: &[Step]) -> Vec<String> {
    let folder = tempfile::tempdir().unwrap();
    let mut script = String::new();
    for step in steps {
        writeln!(script, "{}\necho; echo '{END}'", step.commands).unwrap();
    }
    let binaries = Path::new(env!("CARGO_BIN_EXE_timelake")).parent().unwrap().to_path_buf();
    let path = env::join_paths(iter::once(binaries).chain(env::split_paths(&env::var_os("PATH").unwrap()))).unwrap();
    let out = Command::new("bash")
        .args(["-e", "-u", "-o", "pipefail", "-c", &script])
        .current_dir(folder.path())
        .env("PATH", path)
        .env_remove("TIMELAKE_WAREHOUSE")
        .output()
        .unwrap();
    let printed = String::from_utf8(out.stdout).unwrap();
    let mut outputs: Vec<String> = printed.split(END).map(|output| output.trim().to_owned()).collect();
    outputs.pop();
    let failed = steps.get(outputs.len()).map_or("", |step| &step.commands);
    assert!(out.status.success(), "{failed}\n\n{}", String::from_utf8_lossy(&out.stderr));
    outputs
}

fn pages() -> Vec<PathBuf> {
    let recipes = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../dashboard/app/(site)/docs/recipes");
    let mut pages: Vec<PathBuf> =
        fs::read_dir(recipes).unwrap().map(|entry| entry.unwrap().path().join("page.mdx")).collect();
    pages.retain(|page| page.exists());
    pages.sort();
    pages
}

#[test]
fn recipes_print_what_their_pages_say() {
    let pages = pages();
    assert_ne!(pages.len(), 0, "no recipes found");
    for page in pages {
        let steps = steps(&fs::read_to_string(&page).unwrap());
        assert!(steps.iter().any(|step| step.output.is_some()), "{}: nothing to compare", page.display());
        for (step, printed) in steps.iter().zip(run(&steps)) {
            let Some(expected) = &step.output else { continue };
            assert_eq!(printed, expected.trim(), "\n{}:\n{}", page.display(), step.commands);
        }
    }
}

#[test]
fn a_page_is_read_as_it_is_shown() {
    let page =
        "Text\n\n```bash\na\n\nb\n```\n\n```sql\nSELECT 1\n```\n\n```console\n$ c \\\n    d\n| x |\n  y\n$ e\n```\n";
    let step = |commands: &str, output: Option<&str>| Step {
        commands: commands.to_owned(),
        output: output.map(str::to_owned),
    };
    let expected = [step("a\n\nb", None), step("c \\\n    d", Some("\n| x |\n  y")), step("e", Some(""))];
    assert_eq!(steps(page), expected);
}
