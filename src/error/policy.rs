// The compliance refusal a screening sequencer returns for a send.
// Exports an exact-match predicate over the RPC error text this crate builds.

const REFUSAL: &str = "transaction rejected by chain policy";

/// True when `text` is one endpoint's answer that the sequencer's transaction filter refused
/// the send. The whole node message must match. The ` data=` suffix is ignored: an RPC proxy
/// puts its own envelope there, whose wording ("upstream", "network") describes the relay and
/// not the transaction. A message that only contains the phrase does not match.
pub(crate) fn is_chain_policy_refusal(text: &str) -> bool {
    let head = text.split_once(" data=").map_or(text, |(head, _)| head);
    let mut message = head.trim();
    // Each error layer adds "RPC error: "; the clients add "RPC error <code>: " or "<code>: ".
    while let Some((label, rest)) = message.split_once(": ") {
        let code = label.strip_prefix("RPC error").unwrap_or(label).trim();
        if !code.is_empty() && code.parse::<i64>().is_err() {
            return false;
        }
        message = rest.trim();
    }
    message.eq_ignore_ascii_case(REFUSAL)
}

#[cfg(test)]
mod tests {
    use super::is_chain_policy_refusal;

    #[test]
    fn whole_refusals_match_in_every_client_format() {
        for text in [
            "Transaction rejected by chain policy",
            "RPC error -32000: Transaction rejected by chain policy",
            "RPC error: RPC error -32000: Transaction rejected by chain policy",
            "RPC error: -32000: transaction rejected by chain policy",
            "RPC error -32000: Transaction rejected by chain policy data={\"code\":\"ErrUpstreamsExhausted\"}",
        ] {
            assert!(is_chain_policy_refusal(text), "{text}");
        }
    }

    #[test]
    fn messages_that_only_contain_the_phrase_do_not_match() {
        for text in [
            "",
            "Transaction rejected",
            "RPC error 3: execution reverted: Transaction rejected by chain policy",
            "Post \"https://sequencer.test\": Transaction rejected by chain policy",
            "RPC error -32000: Transaction rejected by chain policy; already known",
            "RPC error -32000: timeout data=Transaction rejected by chain policy",
        ] {
            assert!(!is_chain_policy_refusal(text), "{text}");
        }
    }
}
