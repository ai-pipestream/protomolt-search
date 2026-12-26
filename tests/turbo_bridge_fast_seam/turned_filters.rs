//! Words beside a filter that turn it into something else: the filter is not
//! used then, and its words are searched like any others.

use super::*;

/// The predicates made of `query`, and the text left to search.
fn read(query: &str) -> (String, String) {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    let plan = analyzer.analyze(query).unwrap();
    assert!(!plan.filters.is_empty(), "no filter is read in {query:?}");
    let bound = bind_one_pass_query(&plan, &columns(), None).unwrap();
    (bound.synthesized_cel, bound.residual_text)
}

/// The query has filters, none of which means what it says.
fn assert_all_words(query: &str) {
    assert_eq!(read(query), (String::new(), query.to_owned()), "{query}");
}

#[test]
fn an_excluded_filter_is_searched_as_words() {
    for query in [
        "hotels not in Berlin",
        "hotels outside Berlin",
        "everywhere except Berlin",
        "anywhere but Berlin",
        "chairs not made in Berlin",
        "offices that aren't in Berlin",
        "offices that aren’t in Berlin",
        "no hotels from Berlin in 2024",
        "not in Berlin and Paris",
        "not in Berlin, Paris",
        "hotels other than Berlin",
        "hotels in Berlin excluded",
        "-Berlin hotels",
        "Hotels nicht in Berlin",
        "reports not in 2024",
        "reports except in 2024",
        "laptops not $5000",
        "nothing from Berlin",
        "none of the hotels in Berlin",
        "hotels with the exception of Berlin",
        "hotels, with the exception of Berlin",
        "all hotels but the ones in Berlin",
        "anything but hotels in Berlin",
        "hotels other than those in Berlin",
        "avoid Berlin",
        "ignoring anything from 2024",
        "leaving out 2024",
        "hotels excl. Berlin",
        "hotels save for Berlin",
        "hotels far from Berlin",
        "dont show Berlin",
        "offices that arent in Berlin",
        "hotels unless in Berlin",
        "hotels in Berlin are excluded",
        "hotels in Berlin should be excluded",
        "Hotels weder in Berlin noch in Paris",
        "hotels in Berlin in 2024 are excluded",
        "hotels, Berlin aside",
        "exclude the following: Berlin",
        "hotels excluding the following cities: Berlin, Paris",
        "hotels not: Berlin",
        "hotels except, Berlin",
        "hotels except, of course, Berlin",
        "hotels not, repeat not, in Berlin",
        "no v2.0 laptops from Berlin",
        "anywhere bar Berlin",
        "filter out Berlin",
        "hide Berlin",
        "hotels beyond Berlin",
        "towns north of Berlin",
        "hôtels à l'exception de Berlin",
        "hoteles en todas partes menos Berlin",
    ] {
        assert_all_words(query);
    }
}

#[test]
fn a_filter_that_its_neighbours_turn_is_searched_as_words() {
    for query in [
        // One of several.
        "hotels in Berlin or Paris",
        "hotels in Berlin, Paris or Rome",
        "hotels in either Berlin or Paris",
        "hotels Berlin / Paris",
        "cats in Berlin or dogs in Paris",
        "reports before 2024 or after 2025",
        "laptops $5000 or $7000",
        // A range, of which each filter has one end as the exact value.
        "laptops between $5000 and $7000",
        "laptops $5000-$7000",
        "laptops $5000 - $7000",
        "laptops $5000 to $7000",
        "parcels between 10 kg and 25 kg",
        "parcels between 10 and 25 kg",
        "parcels 10 to 25 kg",
        "logs 2024-03-01..2024-03-05",
        "laptops $5000 or less",
        "laptops $5000 and up",
        "laptops $5000+",
        "laptops $5000 max",
        "laptops $5000 at most",
        "laptops about $5000",
        "laptops ~$5000",
        "laptops close to $5000",
        "laptops $5000 give or take",
        "laptops from $5000",
        "laptops starting at $5000",
        "parcels 10 kg and heavier",
        "reports 2024 at the latest",
        "reports 2024 at the very earliest",
        "laptops $5000 at the most",
        "laptops $5000 more or less",
        "laptops in the $5000 range",
        "laptops upwards of $5000",
        "laptops as low as $5000",
        "laptops within $5000",
        "reports starting in 2024",
        "reports ending in 2024",
        "Berichte ab 2024",
        "Berichte vor 2024",
        "rapports avant 2024",
        "rapporti prima del 2024",
        "Laptops unter $5000",
        // Another moment: the filter has the clock without its zone.
        "logs 2024-03-01 3pm EST",
        "logs 2024-03-01 15:00 UTC+2",
        "logs 2024-03-01 15:00 +02:00",
        "logs 2024-03-01 15:00 America/New_York",
        // Both at once is no document.
        "reports 2023, 2025",
        "reports in 2023 and in 2025",
        "laptops $5000, $7000",
        "laptops over $5000 under $5000",
    ] {
        assert_all_words(query);
    }
}

/// Words that only look like it leave the filter in place.
#[test]
fn a_filter_that_nothing_turns_stays() {
    let berlin = "in geo";
    for (query, predicate, left) in [
        ("cats or dogs in Berlin", berlin, "cats or dogs"),
        (
            "reports not signed, in Berlin",
            berlin,
            "reports not signed,",
        ),
        ("Why not? Hotels in Berlin", berlin, "Why not? Hotels"),
        ("Berlin-based startups", berlin, "-based startups"),
        ("non-smoking hotels in Berlin", berlin, "non-smoking hotels"),
        ("hotels (Berlin)", berlin, "hotels ( )"),
        ("hotels in Berlin, cheap", berlin, "hotels , cheap"),
        ("hotels in Berlin.", berlin, "hotels ."),
        ("laptops not over $5000", "<= 5000.0", "laptops"),
        ("laptops under $5000", "< 5000.0", "laptops"),
        (
            "reports from 2024",
            "doc_date >= 1704067200000000",
            "reports",
        ),
        ("hotels in Berlin, not Paris", berlin, "hotels , not Paris"),
        ("Not today. Hotels in Berlin", berlin, "Not today. Hotels"),
        ("No, hotels in Berlin", berlin, "No, hotels"),
        (
            "not cheap, of course, Berlin",
            berlin,
            "not cheap, of course,",
        ),
        ("cheap hotels: Berlin", berlin, "cheap hotels:"),
        (
            "laptops starting under $5000",
            "< 5000.0",
            "laptops starting",
        ),
        (
            "logs 2024-03-01 3pm - errors",
            "doc_date >= 1709305200000000 && doc_date < 1709308800000000",
            "logs - errors",
        ),
        ("sales so far in Berlin", berlin, "sales so far"),
        ("a weekend away in Berlin", berlin, "a weekend away"),
        ("saving energy in Berlin", berlin, "saving energy"),
        (
            "logs 2024-03-01 3pm read/write",
            "doc_date >= 1709305200000000 && doc_date < 1709308800000000",
            "logs read/write",
        ),
        (
            "hotels in Berlin, breakfast excluded",
            berlin,
            "hotels , breakfast excluded",
        ),
        (
            "reports not before 2024",
            "doc_date >= 1704067200000000",
            "reports",
        ),
        ("laptops over $5000 under $7000", "< 7000.0", "laptops"),
        ("flights from Berlin to Paris", berlin, "flights from to"),
        (
            "reports about 2024",
            "doc_date >= 1704067200000000",
            "reports about",
        ),
    ] {
        let (cel, text) = read(query);
        assert!(cel.contains(predicate), "{query}: {cel}");
        assert_eq!(text, left, "{query}");
    }
}

/// One turned filter leaves the others alone.
#[test]
fn only_the_turned_filter_is_dropped() {
    let (cel, text) = read("hotels in Berlin or Paris before 2024");
    assert_eq!(cel, "doc_date < 1704067200000000");
    assert_eq!(text, "hotels in Berlin or Paris");
    let (cel, text) = read("not in 2024, hotels in Berlin");
    assert!(cel.contains("Berlin") && !cel.contains("doc_date"), "{cel}");
    assert_eq!(text, "not in 2024, hotels");
    let (cel, text) = read("I do not like 2024: hotels in Berlin");
    assert!(cel.contains("Berlin") && !cel.contains("doc_date"), "{cel}");
    assert_eq!(text, "I do not like 2024: hotels");
    let (cel, text) = read("hotels in Berlin, reports 2024 excluded");
    assert!(cel.contains("Berlin") && !cel.contains("doc_date"), "{cel}");
    assert_eq!(text, "hotels , reports 2024 excluded");
    let (cel, text) = read("laptops in Berlin $5000 or less");
    assert!(cel.contains("Berlin"), "{cel}");
    assert_eq!(text, "laptops $5000 or less");
}

/// A clock in a stated zone is the moment it stands for in UTC.
#[test]
fn a_time_with_an_offset_is_the_moment_it_names() {
    for (time, seconds) in [
        ("2024-03-01T15:00:00Z", 1_709_305_200_i64),
        ("2024-03-01T15:00:00+02:00", 1_709_305_200 - 2 * 3600),
        ("2024-03-01T15:00:00-05:00", 1_709_305_200 + 5 * 3600),
        ("2024-03-01T15:00:00+0530", 1_709_305_200 - 5 * 3600 - 1800),
    ] {
        let (cel, text) = read(&format!("logs after {time}"));
        assert_eq!(cel, format!("doc_date > {seconds}000000"), "{time}");
        assert_eq!(text, "logs", "{time}");
    }
}
