//! The words that turn a filter, in lower case: English, German, French,
//! Spanish, Italian, Dutch and Portuguese.

/// Words that exclude what follows them in their clause.
pub(super) const NEGATIONS: &[&str] = &[
    // English
    "not",
    "no",
    "non",
    "never",
    "none",
    "nothing",
    "nobody",
    "nowhere",
    "neither",
    "nor",
    "cannot",
    "without",
    "except",
    "excepting",
    "exclude",
    "excludes",
    "excluding",
    "outside",
    "besides",
    "minus",
    "barring",
    "unless",
    "hardly",
    "avoid",
    "avoiding",
    "skip",
    "skipping",
    "ignore",
    "ignoring",
    "omit",
    "omitting",
    // The same verbs without their apostrophe
    "dont",
    "doesnt",
    "didnt",
    "isnt",
    "arent",
    "aint",
    "wasnt",
    "werent",
    "wont",
    "cant",
    "couldnt",
    "shouldnt",
    "wouldnt",
    "hasnt",
    "havent",
    "hadnt",
    // German
    "nicht",
    "nie",
    "niemals",
    "kein",
    "keine",
    "keinen",
    "weder",
    "ohne",
    "außer",
    "außerhalb",
    "ausgenommen",
    // French
    "pas",
    "jamais",
    "aucun",
    "aucune",
    "ni",
    "sans",
    "sauf",
    "hors",
    "excepté",
    "éviter",
    // Spanish and Portuguese
    "nunca",
    "ningún",
    "ninguno",
    "ninguna",
    "sin",
    "excepto",
    "salvo",
    "fuera",
    "evitar",
    "não",
    "sem",
    "exceto",
    // Italian
    "nessun",
    "nessuno",
    "nessuna",
    "senza",
    "tranne",
    "eccetto",
    "fuori",
    "evitare",
    // Dutch
    "niet",
    "nooit",
    "geen",
    "zonder",
    "behalve",
    "buiten",
];
/// Two words that together exclude what follows them in their clause.
pub(super) const NEGATING_PAIRS: &[(&str, &str)] = &[
    ("other", "than"),
    ("leave", "out"),
    ("leaving", "out"),
    ("filter", "out"),
    ("filtering", "out"),
    ("exception", "of"),
    ("l'exception", "de"),
    ("l’exception", "de"),
    ("excepción", "de"),
    ("ausnahme", "von"),
    ("exclusive", "of"),
];
/// Words for everything, before one of [`BUT`]: "all but", "anywhere bar".
pub(super) const ALL: &[&str] = &[
    "all",
    "any",
    "anyone",
    "anybody",
    "anything",
    "anywhere",
    "every",
    "everyone",
    "everybody",
    "everything",
    "everywhere",
];
/// Words that exclude what follows them in their clause, behind one of
/// [`ALL`].
pub(super) const BUT: &[&str] = &["but", "bar"];
/// Words that exclude or compare only what stands right behind them.
pub(super) const EXCLUDES_NEXT: &[&str] = &[
    "but",
    "than",
    "apart",
    "aside",
    "instead",
    "unlike",
    "beyond",
    "excl",
    "exception",
    "remove",
    "removing",
    "hide",
    "hiding",
    "menos",
];
/// The same with the word that has to follow: "far from Berlin" is not in
/// Berlin, "sales so far in Berlin" are.
pub(super) const EXCLUDES_NEXT_PAIRS: &[(&str, &str)] = &[
    ("away", "from"),
    ("far", "from"),
    ("different", "from"),
    ("save", "for"),
    ("north", "of"),
    ("south", "of"),
    ("east", "of"),
    ("west", "of"),
];
/// Words that exclude what stands right before them in their clause.
pub(super) const EXCLUDES_LAST: &[&str] = &["not", "aside"];
/// Words that exclude what stands anywhere before them in their clause.
pub(super) const EXCLUDES_CLAUSE: &[&str] = &["excluded", "excepted", "ausgenommen", "exclus"];

/// Words between two commas that end no clause: "except, of course, Berlin".
pub(super) const ASIDES: &[&str] = &[
    "of",
    "course",
    "obviously",
    "naturally",
    "please",
    "say",
    "namely",
    "for",
    "example",
    "instance",
    "e",
    "g",
    "i",
    "eg",
    "ie",
    "natürlich",
    "bien",
    "sûr",
    "por",
    "supuesto",
];

/// Words between things of which one is enough.
pub(super) const ALTERNATIVES: &[&str] = &["or", "either", "oder", "entweder", "ou", "o", "oppure"];
/// Words that join two things, or two ends of a range.
pub(super) const JOINS: &[&str] = &["and", "und", "et", "y", "en", "e"];

/// Words between the ends of a range.
pub(super) const RANGE_JOINS: &[&str] = &[
    "to", "through", "thru", "until", "till", "bis", "tot", "à", "a",
];
/// Words before the first end of a range.
pub(super) const RANGE_STARTS: &[&str] = &["between", "zwischen", "entre", "tussen", "tra", "fra"];
/// Words before a value that is not meant to the last digit.
pub(super) const ROUGHLY: &[&str] = &[
    "about",
    "around",
    "approximately",
    "approx",
    "roughly",
    "circa",
    "ca",
    "nearly",
    "almost",
    "near",
    "within",
    "budget",
    "limit",
    "capped",
    "etwa",
    "ungefähr",
    "environ",
    "aproximadamente",
    "ongeveer",
];
/// The same with the word that has to follow.
pub(super) const ROUGHLY_PAIRS: &[(&str, &str)] = &[("close", "to")];
/// Words that open a value or a time to one side, before it: "laptops from
/// $5000", "reports starting in 2024". Most the analyzer reads itself, and
/// then they are no neighbours of the filter.
pub(super) const OPENS_NEXT: &[&str] = &[
    // English
    "from",
    "starting",
    "beginning",
    "ending",
    "past",
    "upwards",
    "excess",
    "as",
    // German
    "ab",
    "seit",
    "vor",
    "nach",
    "bis",
    "über",
    "unter",
    "als",
    "mindestens",
    "höchstens",
    // French
    "dès",
    "depuis",
    "partir",
    "avant",
    "après",
    "jusqu'en",
    "jusqu’en",
    "jusqu'à",
    "jusqu’à",
    "plus",
    "moins",
    // Spanish and Italian
    "desde",
    "hasta",
    "antes",
    "después",
    "da",
    "dal",
    "prima",
    "dopo",
    "fino",
    "più",
    "meno",
    "sotto",
    "sopra",
    "oltre",
    // Dutch
    "vanaf",
    "sinds",
    "voor",
    "na",
    "tot",
    "dan",
    "minstens",
    "hoogstens",
    "onder",
    "boven",
];
/// Words that open a value to one side, after it.
pub(super) const OPENS_LAST: &[&str] = &[
    "max", "maximum", "min", "minimum", "plus", "tops", "onward", "onwards", "upward", "upwards",
    "ish", "range",
];
/// The same after "and": "$5000 and up".
pub(super) const OPENS_LAST_JOINED: &[&str] = &[
    "up", "above", "over", "beyond", "more", "higher", "greater", "later", "after", "newer",
    "onward", "onwards", "upward", "upwards", "down", "below", "under", "less", "lower", "fewer",
    "earlier", "before", "older", "heavier", "lighter", "cheaper", "larger", "bigger", "smaller",
    "longer", "shorter", "taller", "faster", "slower",
];
/// The same after "at" or "at the": "2024 at the latest".
pub(super) const LIMITS: &[&str] = &["least", "most", "latest", "earliest"];

/// What may be joined to the end of a filter without changing it.
pub(super) const HARMLESS_ENDINGS: &[&str] = &["'s", "’s", "-based", "-made", "-born", "-area"];
/// Names of time zones, which the analyzer does not read. A clock in one of
/// them is hours away from the same clock in UTC.
pub(super) const ZONES: &[&str] = &[
    "et", "est", "edt", "ct", "cst", "cdt", "mt", "mst", "mdt", "pt", "pst", "pdt", "eastern",
    "central", "mountain", "pacific", "bst", "wet", "west", "cet", "cest", "eet", "eest", "msk",
    "ist", "sgt", "hkt", "jst", "kst", "awst", "acst", "aest", "aedt", "nzst", "nzdt",
];
/// What a zone's name in the time zone database begins with, before a slash:
/// "America/New_York".
pub(super) const ZONE_AREAS: &[&str] = &[
    "africa",
    "america",
    "antarctica",
    "arctic",
    "asia",
    "atlantic",
    "australia",
    "brazil",
    "canada",
    "chile",
    "etc",
    "europe",
    "indian",
    "mexico",
    "pacific",
    "us",
];
/// Words that say nothing between a filter and the word that turns it.
pub(super) const SKIPPED: &[&str] = &[
    "the", "a", "an", "of", "in", "at", "on", "from", "for", "to", "with", "any", "one", "ones",
    "those", "der", "die", "das", "den", "dem", "von", "im", "le", "la", "les", "de", "en", "el",
    "los", "las", "het", "van", "du", "il", "di", "del", "al",
];
