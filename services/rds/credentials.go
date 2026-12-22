package rds

import (
	"crypto/aes"
	"errors"
	"fmt"
	"regexp"
	"strconv"

	"github.com/cloud-gov/aws-broker/config"
	"github.com/cloud-gov/aws-broker/helpers"
)

type CredentialUtils interface {
	generatePassword(password string, salt string, key string) (string, []byte, error)
	decryptCredential(i *RDSInstance, key string) (string, error)
	getCredentials(i *RDSInstance, password string) (map[string]string, error)
	generateCredentials(settings *config.Settings) (string, string, []byte, error)
}

func formatDBName(database string, dbType string) string {
	switch dbType {
	case "oracle-se1", "oracle-se2":
		return "ORCL"
	default:
		re, _ := regexp.Compile("(i?)[^a-z0-9]")
		return re.ReplaceAllString(database, "")
	}
}

type RDSCredentialUtils struct {
}

func (u *RDSCredentialUtils) generatePassword(password string, salt string, key string) (string, []byte, error) {
	return helpers.EncryptCredential(
		password,
		salt,
		key,
	)
}

func (u *RDSCredentialUtils) decryptCredential(i *RDSInstance, key string) (string, error) {
	return helpers.DecryptCredential(
		i.EncryptionVersion,
		i.Salt,
		i.Password,
		key,
		i.Nonce,
	)
}

func (u *RDSCredentialUtils) getCredentials(i *RDSInstance, password string) (map[string]string, error) {
	var dbScheme string
	var credentials map[string]string

	switch i.DbType {
	case "postgres", "mysql":
		dbScheme = i.DbType
	case "oracle-se1", "oracle-se2":
		dbScheme = "oracle"
	default:
		return nil, errors.New("Cannot generate credentials for unsupported db type: " + i.DbType)
	}

	dbName := formatDBName(i.Database, i.DbType)
	if i.DbType == "oracle-se1" || i.DbType == "oracle-se2" {
		return oracleCredentials(i, password, dbScheme, dbName)
	}

	uri := fmt.Sprintf(
		"%s://%s:%s@%s:%d/%s",
		dbScheme,
		i.Username,
		password,
		i.Host,
		i.Port,
		dbName,
	)

	credentials = map[string]string{
		"uri":      uri,
		"username": i.Username,
		"password": password,
		"host":     i.Host,
		"port":     strconv.FormatInt(i.Port, 10),
		"db_name":  dbName,
		"name":     dbName,
	}

	if i.ReplicaDatabaseHost != "" {
		credentials["replica_host"] = i.ReplicaDatabaseHost
		credentials["replica_uri"] = fmt.Sprintf(
			"%s://%s:%s@%s:%d/%s",
			dbScheme,
			i.Username,
			password,
			i.ReplicaDatabaseHost,
			i.Port,
			dbName,
		)
	}

	return credentials, nil
}

func oracleCredentials(i *RDSInstance, password, scheme, serviceName string) (map[string]string, error) {
	const sslPort int64 = 2484
	descriptor := fmt.Sprintf(
		"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=%s)(PORT=%d))(CONNECT_DATA=(SID=%s)))",
		i.Host,
		sslPort,
		serviceName,
	)
	uri := fmt.Sprintf("%s://%s:%s@%s", scheme, i.Username, password, descriptor)
	jdbcURL := fmt.Sprintf("jdbc:oracle:thin:@%s", descriptor)

	return map[string]string{
		"uri":                 uri,
		"jdbcUrl":             jdbcURL,
		"username":            i.Username,
		"password":            password,
		"host":                i.Host,
		"port":                strconv.FormatInt(sslPort, 10),
		"protocol":            "tcps",
		"service_name":        serviceName,
		"sid":                 serviceName,
		"db_name":             serviceName,
		"name":                serviceName,
		"ssl_required":        "true",
		"ssl_server_dn_match": "true",
	}, nil
}

func (u *RDSCredentialUtils) generateCredentials(
	settings *config.Settings,
) (string, string, []byte, error) {
	salt, err := helpers.GenerateSalt(aes.BlockSize)
	if err != nil {
		return "", "", nil, err
	}
	password := helpers.RandStrNoCaps(25)
	encrypted, nonce, err := u.generatePassword(salt, password, settings.EncryptionKey)
	if err != nil {
		return "", "", nil, err
	}
	return salt, encrypted, nonce, err
}

func generateDatabaseName(
	settings *config.Settings,
) string {
	return settings.DbNamePrefix + helpers.RandStrNoCaps(15)
}

func buildUsername() string {
	return "u" + helpers.RandStrNoCaps(15)
}
