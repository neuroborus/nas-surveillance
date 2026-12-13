use std::{
    io::{self, Write},
    process::ExitCode,
};

use nas_surveillance::{
    cli::{self, CheckedStartup, Invocation, InvocationError, StartupError},
    diagnostics,
};

fn main() -> ExitCode {
    let invocation = match Invocation::parse(std::env::args_os().skip(1)) {
        Ok(invocation) => invocation,
        Err(error) => return failure(InvocationError::EXIT_CODE, error),
    };

    match invocation {
        Invocation::Normal { config } => match cli::run_normal(&config) {
            Ok(_) => ExitCode::SUCCESS,
            Err(error) => failure(StartupError::EXIT_CODE, error),
        },
        Invocation::ValidateConfig { config } => match CheckedStartup::check(&config) {
            Ok(_) => ExitCode::SUCCESS,
            Err(error) => failure(StartupError::EXIT_CODE, error),
        },
        Invocation::DiagnoseSynthetic { output_dir } => {
            match diagnostics::run_synthetic(&output_dir) {
                Ok(completed) => {
                    if completed.is_some() {
                        let _ = writeln!(io::stdout().lock(), "synthetic diagnostic complete");
                    }
                    ExitCode::SUCCESS
                }
                Err(error) => failure(StartupError::EXIT_CODE, error),
            }
        }
    }
}

fn failure(code: u8, error: impl std::fmt::Display) -> ExitCode {
    let _ = writeln!(io::stderr().lock(), "{error}");
    ExitCode::from(code)
}
