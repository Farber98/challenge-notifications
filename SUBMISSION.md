# Submission, Robust Mobile Notifications

**Your name:**
**Email:**
**Link to your fork or solution:**

---

## Stack

(What you used and why, 2–3 sentences.)

## Security

- No authentication. The API is open: anyone who can reach the service can
  register a device token for any user. The service trusts the input it is
  given — an identifier is refused only when it is empty.

## The hardest tradeoffs

(2–3 things that took real thought. We learn the most about you from these.)

1.
2.
3.

## How to run it locally

```bash
# steps to bring up your service against mock_gateway/
```

## Reported metrics

- Delivery rate on the harness:
- Duplicate rate:
- Ordering violations:
- Latency p50 / p95 / p99:
- Behavior under hard kill + restart:

## With another week

With another week I would give every device an internal id and take the
provider's token out of our URLs and out of the lines we print. The token is an
address, not a credential, but it is the one string in our system with power
outside it: together with our provider credentials it aims a push at a
specific phone, and on its own it withdraws a device from the fan-out, which
means one nurse stops getting fall alerts. An internal id carries neither of
those: it can pull one device, and it means nothing to any provider. The token
would stay where the provider needs it, in the join with the provider's own
delivery ledger, and every URL and every log line that names a device would
name the id instead.

The same change removes the last piece of path handling. A token is an
arbitrary provider string, so a client has to percent-encode it, and the route
has to be careful about what the router does to the encoded form. An id is
ours: fixed shape, no escaping, no decoding, nothing for a client to get
wrong.
