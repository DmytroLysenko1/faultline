package main

const (
	eventAuthNotRequired     = "nats.auth_not_required"
	eventAuthProbeUnresolved = "nats.auth_probe_unresolved"
	eventPayloadLimit        = "nats.payload_limit"
	eventProvisionTimeout    = "provision.timed_out"

	reasonAnonymousAdmitted    = "anonymous_admitted"
	reasonPlaintextAllowed     = "plaintext_allowed"
	reasonIdentityNotMapped    = "identity_not_mapped"
	reasonSystemAccountMissing = "system_account_missing"

	hintAnonymousAdmitted    = "give every NATS client an identity and no no_auth_user: hack/natsaccounts"
	hintPlaintextAllowed     = "remove allow_non_tls"
	hintIdentityNotMapped    = "set verify_and_map and name the NATS user exactly as one of the certificate names"
	hintSystemAccountMissing = "enable the system account"
	hintAuthProbeUnresolved  = "every configured NATS URL must answer a dial without identity and the user needs publish " +
		"on $SYS.REQ.USER.INFO; a restart repeats the proof"
	hintInboxPrefixDenied = "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	hintWriteNotDenied = "the NATS user of this link may call the listed subjects; its rights must deny them " +
		"(JetStream API calls that change or destroy streams, consumers, messages or the token bucket, " +
		"and server monitoring); take the rights from the generator output (hack/natsaccounts)"
	hintMaxPayload    = "raise max_payload on the NATS server to the need the error names"
	hintTopologyDrift = "run faultline provision; immutable fields — runbook streams: changing partitions or replicas"

	stageConnDial          = "conn/dial"
	eventInboxPrefixDenied = "nats.inbox_prefix_denied"
)

type authRefusal struct {
	reason string
	hint   string
}
