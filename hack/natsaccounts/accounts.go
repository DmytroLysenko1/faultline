package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

const (
	systemAccount   = "SYS"
	appAccount      = "APP"
	tokensAccount   = "TOKENS"
	ingesterRole    = "ingester"
	processorRole   = "processor"
	allRole         = "all"
	provisionerUser = "provisioner"
	tokensUser      = "tokens"
	unlimited       = -1
	preloadEntry    = "  %s: %s\n"
	confTemplate    = "operator: %s\nsystem_account: %s\nresolver: MEMORY\nresolver_preload: {\n%s}\n"
)

type account struct {
	keys   nkeys.KeyPair
	public string
	claims *jwt.AccountClaims
}

type user struct {
	name      string
	account   *account
	rights    *jwt.Permissions
	apiPrefix natsjs.APIPrefix
}

type accounts struct {
	operator nkeys.KeyPair
	system   *account
	app      *account
	tokens   *account
}

type tokenService struct {
	subject      string
	localSubject string
}

func roles() []string {
	return []string{
		ingesterRole,
		processorRole,
		allRole,
	}
}

func newAccounts() (*accounts, error) {
	operator, err := nkeys.CreateOperator()
	if err != nil {
		return nil, fmt.Errorf("operator key: %w", err)
	}
	system, systemErr := newAccount(systemAccount, false)
	app, appErr := newAccount(appAccount, true)
	home, homeErr := newAccount(tokensAccount, true)
	if err := errors.Join(systemErr, appErr, homeErr); err != nil {
		return nil, err
	}
	set := &accounts{
		operator: operator,
		system:   system,
		app:      app,
		tokens:   home,
	}
	if err := set.importTokens(); err != nil {
		return nil, err
	}
	return set, nil
}

func newAccount(name string, jetStream bool) (*account, error) {
	keys, public, err := newKeys(nkeys.CreateAccount, "account "+name)
	if err != nil {
		return nil, err
	}
	return &account{
		keys:   keys,
		public: public,
		claims: accountClaims(name, public, jetStream),
	}, nil
}

func newKeys(create func() (nkeys.KeyPair, error), label string) (nkeys.KeyPair, string, error) {
	keys, err := create()
	if err != nil {
		return nil, "", fmt.Errorf("%s key: %w", label, err)
	}
	public, err := keys.PublicKey()
	if err != nil {
		return nil, "", fmt.Errorf("%s public key: %w", label, err)
	}
	return keys, public, nil
}

func accountClaims(name, public string, jetStream bool) *jwt.AccountClaims {
	claims := jwt.NewAccountClaims(public)
	claims.Name = name
	if jetStream {
		claims.Limits.JetStreamLimits = unlimitedJetStream()
	}
	return claims
}

func unlimitedJetStream() jwt.JetStreamLimits {
	return jwt.JetStreamLimits{
		MemoryStorage: unlimited,
		DiskStorage:   unlimited,
		Streams:       unlimited,
		Consumer:      unlimited,
	}
}

func tokenServices() []tokenService {
	return []tokenService{
		{
			subject:      natsjs.LocalAPIPrefix.StreamInfo(tokens.StreamName),
			localSubject: tokens.IsolatedAPIPrefix.StreamInfo(tokens.StreamName),
		},
		{
			subject:      natsjs.LocalAPIPrefix.MsgGet(tokens.StreamName),
			localSubject: tokens.IsolatedAPIPrefix.MsgGet(tokens.StreamName),
		},
	}
}

func (a *accounts) importTokens() error {
	for _, service := range tokenServices() {
		if err := a.shareTokens(service); err != nil {
			return err
		}
	}
	return nil
}

func (a *accounts) shareTokens(service tokenService) error {
	a.tokens.claims.Exports.Add(service.export())
	token, err := a.grantApp(service)
	if err != nil {
		return err
	}
	a.app.claims.Imports.Add(service.importFrom(a.tokens.public, token))
	return nil
}

func (a *accounts) grantApp(service tokenService) (string, error) {
	activation := jwt.NewActivationClaims(a.app.public)
	activation.ImportSubject = jwt.Subject(service.subject)
	activation.ImportType = jwt.Service
	token, err := activation.Encode(a.tokens.keys)
	if err != nil {
		return "", fmt.Errorf("activation %s: %w", service.subject, err)
	}
	return token, nil
}

func (s tokenService) export() *jwt.Export {
	return &jwt.Export{
		Name:     s.subject,
		Subject:  jwt.Subject(s.subject),
		Type:     jwt.Service,
		TokenReq: true,
	}
}

func (s tokenService) importFrom(exporter, activation string) *jwt.Import {
	return &jwt.Import{
		Name:         s.subject,
		Subject:      jwt.Subject(s.subject),
		Account:      exporter,
		Token:        activation,
		LocalSubject: jwt.RenamingSubject(s.localSubject),
		Type:         jwt.Service,
	}
}

func (a *accounts) users() []*user {
	return append(lo.Map(roles(), a.roleUser), a.appUser(provisionerUser, provisionerRights()), a.tokensOwner())
}

func (a *accounts) roleUser(role string, _ int) *user {
	return a.appUser(role, roleRights(role))
}

func (a *accounts) appUser(name string, rights *jwt.Permissions) *user {
	return &user{
		name:      name,
		account:   a.app,
		rights:    rights,
		apiPrefix: tokens.IsolatedAPIPrefix,
	}
}

func (a *accounts) tokensOwner() *user {
	return &user{
		name:      tokensUser,
		account:   a.tokens,
		rights:    permissions(tokens.CommandDeny(), nil, nil),
		apiPrefix: natsjs.LocalAPIPrefix,
	}
}

func roleRights(role string) *jwt.Permissions {
	deny := slices.Concat(
		tokens.RoleDeny(),
		[]string{natsjs.InboxDeny},
		natsjs.StreamWriteDeny(),
		natsjs.StreamDestroyDeny(lease.Bucket, checkpoint.PointerBucket),
		natsjs.MonitorDeny(),
	)
	if role == ingesterRole {
		deny = append(deny, natsjs.PublishOnlyDeny()...)
	}
	return permissions(deny, natsjs.RoleSubAllow(role), natsjs.RoleSubDeny(tokens.IsolatedAPIPrefix))
}

func provisionerRights() *jwt.Permissions {
	deny := slices.Concat(tokens.RoleDeny(), []string{natsjs.InboxDeny}, natsjs.MonitorDeny())
	return permissions(deny, natsjs.RoleSubAllow(provisionerUser), natsjs.RoleSubDeny(tokens.IsolatedAPIPrefix))
}

func permissions(publishDeny, subscribeAllow, subscribeDeny []string) *jwt.Permissions {
	rights := &jwt.Permissions{}
	rights.Pub.Deny.Add(publishDeny...)
	rights.Sub.Allow.Add(subscribeAllow...)
	rights.Sub.Deny.Add(subscribeDeny...)
	return rights
}

func (a *accounts) conf() (string, error) {
	operatorToken, err := a.operatorToken()
	if err != nil {
		return "", err
	}
	preload, err := a.preload()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(confTemplate, operatorToken, a.system.public, preload), nil
}

func (a *accounts) operatorToken() (string, error) {
	operatorPublic, err := a.operator.PublicKey()
	if err != nil {
		return "", fmt.Errorf("operator public key: %w", err)
	}
	token, err := jwt.NewOperatorClaims(operatorPublic).Encode(a.operator)
	if err != nil {
		return "", fmt.Errorf("operator claims: %w", err)
	}
	return token, nil
}

func (a *accounts) preload() (string, error) {
	var preload strings.Builder
	for _, signed := range []*account{a.system, a.app, a.tokens} {
		token, err := signed.claims.Encode(a.operator)
		if err != nil {
			return "", fmt.Errorf("account %s claims: %w", signed.claims.Name, err)
		}
		fmt.Fprintf(&preload, preloadEntry, signed.public, token)
	}
	return preload.String(), nil
}

func (u *user) creds() ([]byte, error) {
	keys, public, err := newKeys(nkeys.CreateUser, "user "+u.name)
	if err != nil {
		return nil, err
	}
	token, err := u.signClaims(public)
	if err != nil {
		return nil, err
	}
	seed, err := keys.Seed()
	if err != nil {
		return nil, fmt.Errorf("user %s seed: %w", u.name, err)
	}
	return jwt.FormatUserConfig(token, seed)
}

func (u *user) signClaims(public string) (string, error) {
	claims := jwt.NewUserClaims(public)
	claims.Name = u.name
	claims.Permissions = *u.rights
	token, err := claims.Encode(u.account.keys)
	if err != nil {
		return "", fmt.Errorf("user %s claims: %w", u.name, err)
	}
	return token, nil
}
