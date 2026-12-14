package elasticache

import (
	"context"
	"net/mail"

	cfclient "github.com/cloudfoundry/go-cfclient/v3/client"
	cfconfig "github.com/cloudfoundry/go-cfclient/v3/config"
	"github.com/cloudfoundry/go-cfclient/v3/resource"
)

// CFNotifyClientInterface looks up org/space managers and developers to
// notify, per cloud-gov/buildpack-notify's cf.go.
type CFNotifyClientInterface interface {
	GetSpace(ctx context.Context, spaceGUID string) (*resource.Space, error)
	ListOrganizationUsersWithRole(ctx context.Context, organizationGUID string, roleTypes []resource.OrganizationRoleType) ([]*resource.User, error)
	ListSpaceUsersWithRole(ctx context.Context, spaceGUID string, roleTypes []resource.SpaceRoleType) ([]*resource.User, error)
}

// cfNotifyClient is the production implementation.
type cfNotifyClient struct {
	client *cfclient.Client
}

// NewCFNotifyClient builds a client-credentials authenticated CF client.
func NewCFNotifyClient(cfApiURL, cfApiClientID, cfApiClientSecret string) (CFNotifyClientInterface, error) {
	cfg, err := cfconfig.New(cfApiURL, cfconfig.ClientCredentials(cfApiClientID, cfApiClientSecret))
	if err != nil {
		return nil, err
	}
	client, err := cfclient.New(cfg)
	if err != nil {
		return nil, err
	}
	return &cfNotifyClient{client: client}, nil
}

func (c *cfNotifyClient) GetSpace(ctx context.Context, spaceGUID string) (*resource.Space, error) {
	return c.client.Spaces.Get(ctx, spaceGUID)
}

func (c *cfNotifyClient) ListOrganizationUsersWithRole(ctx context.Context, organizationGUID string, roleTypes []resource.OrganizationRoleType) ([]*resource.User, error) {
	opts := cfclient.NewRoleListOptions()
	opts.OrganizationGUIDs.EqualTo(organizationGUID)
	opts.WithOrganizationRoleType(roleTypes...)

	_, users, err := c.client.Roles.ListIncludeUsersAll(ctx, opts)
	if err != nil {
		return nil, err
	}
	return users, nil
}

func (c *cfNotifyClient) ListSpaceUsersWithRole(ctx context.Context, spaceGUID string, roleTypes []resource.SpaceRoleType) ([]*resource.User, error) {
	opts := cfclient.NewRoleListOptions()
	opts.SpaceGUIDs.EqualTo(spaceGUID)
	opts.WithSpaceRoleType(roleTypes...)

	_, users, err := c.client.Roles.ListIncludeUsersAll(ctx, opts)
	if err != nil {
		return nil, err
	}
	return users, nil
}

// notifyRecipientOrgRoleTypes/notifyRecipientSpaceRoleTypes are the CF
// roles who receive notifications.
var notifyRecipientOrgRoleTypes = []resource.OrganizationRoleType{
	resource.OrganizationRoleManager,
}

var notifyRecipientSpaceRoleTypes = []resource.SpaceRoleType{
	resource.SpaceRoleDeveloper,
}

// getNotifyRecipientEmails returns deduplicated, valid-email usernames for
// a space's org managers and space developers.
func getNotifyRecipientEmails(ctx context.Context, cfClient CFNotifyClientInterface, spaceGUID string) ([]string, error) {
	space, err := cfClient.GetSpace(ctx, spaceGUID)
	if err != nil {
		return nil, err
	}
	if space.Relationships == nil || space.Relationships.Organization == nil || space.Relationships.Organization.Data == nil {
		return nil, nil
	}
	organizationGUID := space.Relationships.Organization.Data.GUID

	orgUsers, err := cfClient.ListOrganizationUsersWithRole(ctx, organizationGUID, notifyRecipientOrgRoleTypes)
	if err != nil {
		return nil, err
	}
	spaceUsers, err := cfClient.ListSpaceUsersWithRole(ctx, spaceGUID, notifyRecipientSpaceRoleTypes)
	if err != nil {
		return nil, err
	}

	seen := map[string]bool{}
	var emails []string
	for _, user := range append(orgUsers, spaceUsers...) {
		email := user.Username
		if email == "" {
			continue
		}
		if _, err := mail.ParseAddress(email); err != nil {
			continue
		}
		if seen[email] {
			continue
		}
		seen[email] = true
		emails = append(emails, email)
	}

	return emails, nil
}
