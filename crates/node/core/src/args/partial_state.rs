use alloy_primitives::Address;
use clap::Args;
use std::path::PathBuf;

/// Command-line settings for partial state.
#[derive(Debug, Default, Args, Clone, PartialEq, Eq)]
#[command(next_help_heading = "Partial State")]
pub struct PartialStateArgs {
    /// Flag indicating whether the node should be enabled for partial state.
    #[arg(long = "partial-state")]
    pub enabled: bool,
    /// Contracts whose storage and bytecode should be retained
    #[arg(long = "partial-state.contracts", value_delimiter = ',')]
    pub contracts: Vec<Address>,
    /// Path to a JSON file containing tracked contract addresses.
    #[arg(long = "partial-state.contracts-file", value_name = "PATH")]
    pub contracts_file: Option<PathBuf>,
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

    #[test]
    fn test_partial_state_args_nothing() {
        let args = CommandParser::<PartialStateArgs>::try_parse_from(["reth"])
            .expect("The partial-state flag should parse and return nothing")
            .args;
        assert!(args.contracts.is_empty());
        assert!(args.contracts_file.is_none());
    }

    #[test]
    fn test_partial_state_one_address() {
        let first = "0x0000000000000000000000000000000000000001".parse::<Address>().unwrap();
        let formatted_first = format!("{first}");
        let args = CommandParser::<PartialStateArgs>::try_parse_from([
            "reth",
            "--partial-state.contracts",
            formatted_first.as_str(),
        ])
        .expect("one contract address should parse")
        .args;
        assert_eq!(vec![first], args.contracts);
        assert!(!args.enabled);
    }

    #[test]
    fn test_partial_state_comma_separated() {
        let first = "0x0000000000000000000000000000000000000001".parse::<Address>().unwrap();
        let second = "0x0000000000000000000000000000000000000002".parse::<Address>().unwrap();
        let combined = format!("{first},{second}");
        let args = CommandParser::<PartialStateArgs>::try_parse_from([
            "reth",
            "--partial-state.contracts",
            combined.as_str(),
        ])
        .expect("Both contract addresses should parse")
        .args;

        assert_eq!(args.contracts, vec![first, second]);
        assert!(!args.enabled)
    }

    #[test]
    fn test_partial_state_repeated_contracts_flag() {
        let first = "0x0000000000000000000000000000000000000001".parse::<Address>().unwrap();
        let second = "0x0000000000000000000000000000000000000002".parse::<Address>().unwrap();

        let formatted_first = format!("{first}");
        let formatted_second = format!("{second}");

        let args = CommandParser::<PartialStateArgs>::try_parse_from([
            "reth",
            "--partial-state.contracts",
            formatted_first.as_str(),
            "--partial-state.contracts",
            formatted_second.as_str(),
        ])
        .expect("It should parse both addresses")
        .args;

        assert_eq!(args.contracts, vec![first, second]);
        assert!(!args.enabled);
    }

    #[test]
    fn test_partial_state_invalid_address() {
        let args = CommandParser::<PartialStateArgs>::try_parse_from([
            "reth",
            "--partial-state.contracts",
            "0xjkragfnisajgfljirfgr",
        ]);
        assert!(args.is_err());
    }

    #[test]
    fn test_partial_state_file_path() {
        let args = CommandParser::<PartialStateArgs>::try_parse_from([
            "reth",
            "--partial-state.contracts-file",
            "tracked-contracts.json",
        ])
        .expect("the pathfile should parse")
        .args;
        assert_eq!(args.contracts_file, Some(PathBuf::from("tracked-contracts.json")));
        assert!(args.contracts.is_empty());
        assert!(!args.enabled);
    }
}
