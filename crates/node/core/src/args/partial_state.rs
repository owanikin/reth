use clap::Args;

/// Command-line settings for partial state.
#[derive(Debug, Default, Args, Clone, PartialEq, Eq)]
#[command(next_help_heading = "Partial State")]
pub struct PartialStateArgs {
    /// Flag indicating whether the node should be enabled for partial state.
    #[arg(long = "partial-state")]
    pub enabled: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// A helper type to parse Args more easily
    #[derive(Parser)]
    struct CommandParser<T: Args> {
        #[command(flatten)]
        args: T,
    }

    #[test]
    fn test_parse_partial_state_arg_true() {
        let args = CommandParser::<PartialStateArgs>::try_parse_from(["reth", "--partial-state"])
            .expect("This partial-state flag should parse")
            .args;
        assert!(args.enabled);
    }

    #[test]
    fn test_partial_state_arg_false() {
        let default_args = PartialStateArgs::default();
        let args = CommandParser::<PartialStateArgs>::try_parse_from(["reth"])
            .expect("This partial-state flag should parse")
            .args;

        assert_eq!(args, default_args);
        assert!(!args.enabled);
    }
}
