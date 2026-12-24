//! The command line of a test binary that is one libtest-mimic trial.

use libtest_mimic::{Arguments, Trial};

/// libtest's flags that take the next argument as their value, so it is not
/// read as a filter.
const VALUE_FLAGS: [&str; 6] = [
    "--test-threads",
    "--logfile",
    "--skip",
    "--color",
    "--format",
    "-Z",
];

/// libtest's arguments for `trial`. libtest takes any number of positional
/// filters and runs a test any of them names; libtest-mimic takes one, so
/// the filters are set aside and the one that names `trial`, if any, is the
/// filter it gets.
pub fn arguments(trial: &Trial) -> Arguments {
    let mut argv = std::env::args_os();
    let mut flags: Vec<std::ffi::OsString> = argv.next().into_iter().collect();
    let mut filters = Vec::new();
    let mut positional_only = false;
    while let Some(arg) = argv.next() {
        let text = arg.to_string_lossy().into_owned();
        if positional_only || !text.starts_with('-') {
            filters.push(text);
        } else if text == "--" {
            positional_only = true;
        } else {
            flags.push(arg);
            if VALUE_FLAGS.contains(&text.as_str()) {
                flags.extend(argv.next());
            }
        }
    }
    let args = Arguments::from_iter(flags);
    let with = |filter: &String| Arguments {
        filter: Some(filter.clone()),
        ..args.clone()
    };
    let filter = filters
        .iter()
        .find(|filter| !with(filter).is_filtered_out(trial))
        .or(filters.first())
        .cloned();
    Arguments { filter, ..args }
}
