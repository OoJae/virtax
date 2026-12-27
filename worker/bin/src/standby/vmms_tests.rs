use super::*;

const NOW: Duration = Duration::from_secs(1);

fn pair(generation: u64) -> Pair {
    Pair { generation, run: 8 }
}

fn word(standby: Option<(u64, bool)>) -> wire::Gate {
    wire::Gate {
        machine: String::from("m"),
        generation: standby.map_or(1, |(generation, _)| generation),
        standby: standby.map(|(_, counts)| wire::gate::StandsBy {
            run: 8,
            at: String::from("10.0.0.2:7403"),
            counts,
            goes_on: false,
            key: vec![1; 32],
        }),
        agreed_to: 5,
    }
}

fn at(socket: &str) -> BTreeMap<MachineId, PathBuf> {
    BTreeMap::from([(MachineId::from("m"), PathBuf::from(socket))])
}

fn found(socket: &str) -> Vmms {
    let mut vmms = Vmms::default();
    vmms.run_in(&at(socket));
    vmms
}

/// Says `word` to the vmm at `socket`, which answers with `stands`.
fn hears(vmms: &mut Vmms, socket: &str, word: &wire::Gate, stands: Option<Pair>, now: Duration) {
    let standby = word.standby.as_ref().map(|_| pair(word.generation));
    let told = vmms.tells("m", word, standby, now);
    assert_eq!(told.as_deref(), Some(Path::new(socket)));
    vmms.answers(
        "m",
        Path::new(socket),
        word.clone(),
        Answer::Stands(stands),
        now,
    );
}

/// An earlier run of the program may have told it of a standby that has ended
/// since: nothing would leave there any more.
#[test]
fn a_vmm_that_was_found_is_told_even_that_there_is_no_standby() {
    let mut vmms = found("one");
    assert!(vmms.may_lack("m", None) && vmms.is_behind());
    hears(&mut vmms, "one", &word(None), None, NOW);
    assert!(!vmms.may_lack("m", None) && !vmms.is_behind());
    assert_eq!(vmms.tells("m", &word(None), None, NOW * 2), None);
}

#[test]
fn a_vmm_is_asked_again_until_its_standby_has_said_its_first_yes() {
    let mut vmms = found("one");
    let first = word(Some((2, false)));
    hears(&mut vmms, "one", &first, None, NOW);
    assert!(!vmms.wait_for("m", pair(2)));
    assert_eq!(vmms.tells("m", &first, Some(pair(2)), NOW), None, "so soon");
    let now = NOW + BEATS_EVERY;
    assert!(vmms.tells("m", &first, Some(pair(2)), now).is_some());
    assert_eq!(
        vmms.tells("m", &first, Some(pair(2)), now * 2),
        None,
        "it has not answered the last one"
    );
    let stands = Answer::Stands(Some(pair(2)));
    vmms.answers("m", Path::new("one"), first.clone(), stands, now);
    assert!(vmms.wait_for("m", pair(2)) && !vmms.wait_for("m", pair(3)));
    assert_eq!(vmms.tells("m", &first, Some(pair(2)), now * 2), None);

    // From now on the cluster counts on it, and later it ends.
    let counts = word(Some((2, true)));
    hears(&mut vmms, "one", &counts, Some(pair(2)), now * 2);
    assert!(vmms.is_behind(), "the word that opens it must not wait");
    hears(&mut vmms, "one", &word(None), None, now * 3);
    assert!(!vmms.wait_for("m", pair(2)) && !vmms.is_behind());
}

/// What the last one held counts no more from the moment on that the next one
/// is told: nothing else keeps that one shut.
#[test]
fn a_new_vmm_is_told_before_it_has_the_machine_when_the_standby_counts() {
    let mut vmms = found("one");
    let word_of_it = word(Some((2, false)));
    hears(&mut vmms, "one", &word_of_it, Some(pair(2)), NOW);
    assert!(vmms.wait_for("m", pair(2)));
    let counts = word(Some((2, true)));
    assert!(vmms.begins("m", Path::new("two"), Some(&counts)));
    assert!(!vmms.wait_for("m", pair(2)));
    // The worker's list still has the last one, which may still answer.
    vmms.run_in(&at("one"));
    assert!(!vmms.may_lack("m", Some(pair(2))));
    let stands = Answer::Stands(Some(pair(2)));
    vmms.answers("m", Path::new("one"), counts.clone(), stands, NOW);
    assert!(!vmms.wait_for("m", pair(2)));
    vmms.answers("m", Path::new("two"), counts, stands, NOW);
    assert!(
        !vmms.wait_for("m", pair(2)),
        "it does not have the machine yet"
    );
    vmms.run_in(&at("two"));
    assert!(vmms.wait_for("m", pair(2)));
    vmms.run_in(&BTreeMap::new());
    assert!(!vmms.wait_for("m", pair(2)), "its machine has ended");
}

#[test]
fn a_new_vmm_is_told_beside_the_start_of_what_nobody_counts_on() {
    let mut vmms = Vmms::default();
    assert!(!vmms.begins("m", Path::new("one"), Some(&word(None))));
    vmms.run_in(&at("one"));
    assert!(!vmms.may_lack("m", None), "a new one is open");
    let not_yet = word(Some((2, false)));
    assert!(!vmms.begins("m", Path::new("two"), Some(&not_yet)));
    vmms.run_in(&at("two"));
    hears(&mut vmms, "two", &not_yet, None, NOW);
    assert!(!vmms.begins("m", Path::new("three"), None));
    vmms.run_in(&at("three"));
    assert!(vmms.may_lack("m", None), "nobody knew what to tell it");
    vmms.begins("m", Path::new("four"), None);
    vmms.keep(|_| false);
    assert_eq!(vmms.machines().count(), 0, "its machine is none any more");
}

#[test]
fn a_vmm_that_does_not_answer_is_told_again_and_one_from_before_is_not() {
    let mut vmms = found("one");
    let not_yet = word(Some((2, false)));
    let tells = |vmms: &mut Vmms, now| vmms.tells("m", &not_yet, Some(pair(2)), now).is_some();
    assert!(tells(&mut vmms, NOW));
    let one = Path::new("one");
    vmms.answers("m", one, not_yet.clone(), Answer::Failed, NOW);
    assert!(!tells(&mut vmms, NOW + ASKED_AGAIN / 2));
    let now = NOW + ASKED_AGAIN;
    assert!(tells(&mut vmms, now));
    vmms.answers("m", one, not_yet.clone(), Answer::Older, now);
    assert!(!vmms.may_lack("m", Some(pair(2))) && !vmms.wait_for("m", pair(2)));
}

#[test]
fn no_more_than_some_are_told_at_once() {
    let mut vmms = Vmms::default();
    let ids: Vec<String> = (0..100).map(|number| format!("m-{number}")).collect();
    let sockets = ids
        .iter()
        .map(|id| (MachineId(id.clone()), PathBuf::from(id)));
    vmms.run_in(&sockets.collect());
    let told = |vmms: &mut Vmms| {
        ids.iter()
            .filter(|id| vmms.tells(id, &word(None), None, NOW).is_some())
            .count()
    };
    assert_eq!(told(&mut vmms), AT_ONCE);
    let first = Path::new("m-0");
    vmms.answers("m-0", first, word(None), Answer::Stands(None), NOW);
    assert_eq!(told(&mut vmms), 1);
}
