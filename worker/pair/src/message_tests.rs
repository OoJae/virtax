use super::*;

fn question() -> Question {
    Question {
        pair: Pair {
            generation: 3,
            run: u64::MAX - 1,
        },
        number: 9,
    }
}

fn each() -> Vec<Message> {
    let machine = String::from("m-1");
    vec![
        Message::Asks {
            machine: machine.clone(),
            asker: 5,
            question: question(),
            lives: true,
        },
        Message::Asks {
            machine: machine.clone(),
            asker: 5,
            question: question(),
            lives: false,
        },
        Message::Yes {
            machine,
            asker: 5,
            question: question(),
        },
        Message::Lives {
            node: "w".repeat(Message::LONGEST_NAME),
            beat: Beat {
                no_cluster: false,
                no_pool: true,
                no_program: true,
            },
        },
    ]
}

#[test]
fn each_comes_back_as_it_was_sent() {
    for message in each() {
        let bytes = message.to_bytes().expect("the name is short enough");
        assert!(bytes.len() <= Message::LONGEST);
        assert_eq!(Message::from_bytes(&bytes), Some(message));
    }
}

#[test]
fn one_that_is_cut_short_or_has_more_is_none() {
    for message in each() {
        let bytes = message.to_bytes().expect("the name is short enough");
        for end in 0..bytes.len() {
            assert_eq!(Message::from_bytes(&bytes[..end]), None);
        }
        let longer = [bytes.as_slice(), &[0]].concat();
        assert_eq!(Message::from_bytes(&longer), None);
    }
}

#[test]
fn a_name_that_is_too_long_is_not_sent_shortened() {
    let message = Message::Lives {
        node: "w".repeat(Message::LONGEST_NAME + 1),
        beat: Beat::default(),
    };
    assert_eq!(message.to_bytes(), None);
}
