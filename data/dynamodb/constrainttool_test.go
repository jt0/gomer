package dynamodb_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/jt0/gomer/_test/assert"
	"github.com/jt0/gomer/constraint"
	"github.com/jt0/gomer/data"
	ddb "github.com/jt0/gomer/data/dynamodb"
	ddbtest "github.com/jt0/gomer/data/dynamodb/_test"
)

const testTableName = "gomer_constraint_test"

// Test fixtures

type User struct {
	TenantId string `db.keys:"pk"`
	Id       string `db.keys:"sk"`
	Email    string `db.keys:"gsi_1:pk" db.constraints:"unique"` // atypical, but set this way for testing
	Name     string
}

func (u *User) TypeName() string             { return "User" }
func (u *User) NewQueryable() data.Queryable { return &Users{} }
func (*User) New() data.Persistable          { return new(User) }

type Users struct {
	data.BaseQueryable
	TenantId string
	Email    string
}

func (q *Users) TypeName() string      { return "User" }
func (q *Users) ItemTemplate() any     { return q }
func (q *Users) New() data.Persistable { return new(User) }

type Account struct {
	TenantId string `db.keys:"pk"`
	Id       string `db.keys:"sk"`
	Email    string `db.keys:"lsi_1:sk" db.constraints:"unique(TenantId)"` // more typical
	Plan     string
}

func (a *Account) TypeName() string             { return "Account" }
func (a *Account) NewQueryable() data.Queryable { return &Accounts{} }
func (*Account) New() data.Persistable          { return new(Account) }

type Accounts struct {
	data.BaseQueryable
	TenantId string
	Email    string
}

func (q *Accounts) TypeName() string      { return "Account" }
func (q *Accounts) ItemTemplate() any     { return q }
func (q *Accounts) New() data.Persistable { return new(Account) }

// Test setup

func setupStore(t *testing.T, persistables ...data.Persistable) (data.Store, *dynamodb.Client) {
	client, isLocal, err := ddbtest.NewClient()
	assert.Success(t, err)

	if !isLocal {
		t.Skip("Skipping test: DDB_LOCAL not set")
	}

	// Create table definition
	tableDef := &ddbtest.TableDefinition{}
	tableDef.WithTableName(testTableName).
		WithAttributeDefinition("PK", types.ScalarAttributeTypeS).
		WithAttributeDefinition("SK", types.ScalarAttributeTypeS).
		WithAttributeDefinition("GSI1PK", types.ScalarAttributeTypeS).
		WithAttributeDefinition("LSI1SK", types.ScalarAttributeTypeS).
		WithKeySchema("PK", types.KeyTypeHash).
		WithKeySchema("SK", types.KeyTypeRange).
		WithLsi("lsi_1", []types.KeySchemaElement{
			{AttributeName: ddbtest.Ptr("PK"), KeyType: types.KeyTypeHash},
			{AttributeName: ddbtest.Ptr("LSI1SK"), KeyType: types.KeyTypeRange},
		}, types.Projection{ProjectionType: types.ProjectionTypeAll}).
		WithGsi("gsi_1", []types.KeySchemaElement{
			{AttributeName: ddbtest.Ptr("GSI1PK"), KeyType: types.KeyTypeHash},
		}, types.Projection{ProjectionType: types.ProjectionTypeAll})

	tableDef.Create(client)

	store, ge := ddb.Store(testTableName, &ddb.Configuration{
		DynamoDb:           client,
		MaxResultsDefault:  100,
		MaxResultsMax:      1000,
		ConsistencyDefault: ddb.Preferred,
	})
	assert.Success(t, ge)
	assert.Success(t, store.AddPersistables(persistables...))

	return store, client
}

func deleteTable(t *testing.T, client *dynamodb.Client) {
	err := ddbtest.DeleteTable(client, testTableName)
	assert.Success(t, err)
}

func cleanupTable(t *testing.T, client *dynamodb.Client) {
	err := ddbtest.DeleteAllTableData(client, testTableName)
	assert.Success(t, err)
}

// Tests

func TestConstraintTool_Create(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(store data.Store) // Optional setup before the test
		persistable data.Persistable
		expectError bool
	}{
		{
			name:        "unique email - first create succeeds",
			persistable: &User{Id: "user1", Email: "test@example.com", TenantId: "tenant1", Name: "Test User"},
			expectError: false,
		},
		{
			name: "unique email - duplicate fails",
			setup: func(store data.Store) {
				user1 := &User{Id: "user2", Email: "duplicate@example.com", TenantId: "tenant1", Name: "Second User"}
				ge := store.Create(context.Background(), user1)
				assert.Success(t, ge)
			},
			persistable: &User{Id: "user3", Email: "duplicate@example.com", TenantId: "tenant1", Name: "Third User"},
			expectError: true,
		},
	}

	store, client := setupStore(t, &User{})
	defer deleteTable(t, client)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				tt.setup(store)
			}

			ge := store.Create(context.Background(), tt.persistable)

			if tt.expectError {
				assert.ErrorType(t, ge, constraint.NotSatisfied(nil))
			} else {
				assert.Success(t, ge)
			}
		})
	}
}

func TestConstraintTool_Update(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(store data.Store)
		toUpdate    *User
		update      *User
		expectError bool
	}{
		{
			name: "update to unique email succeeds",
			setup: func(store data.Store) {
				user1 := &User{Id: "user1", Email: "user1@example.com", TenantId: "tenant1", Name: "User One"}
				assert.Success(t, store.Create(context.Background(), user1))
			},
			toUpdate:    &User{Id: "user2", TenantId: "tenant1", Email: "user2@example.com", Name: "User Two"},
			update:      &User{Id: "user2", TenantId: "tenant1", Email: "newemail@example.com"},
			expectError: false,
		},
		{
			name: "update to duplicate email fails",
			setup: func(store data.Store) {
				user1 := &User{Id: "user1", Email: "user1@example.com", TenantId: "tenant1", Name: "User One"}
				assert.Success(t, store.Create(context.Background(), user1))
			},
			toUpdate:    &User{Id: "user2", TenantId: "tenant1", Email: "user2@example.com", Name: "User Two"},
			update:      &User{Id: "user2", TenantId: "tenant1", Email: "user1@example.com"},
			expectError: true,
		},
		{
			name:        "update non-constrained field succeeds without validation",
			setup:       func(store data.Store) {},
			toUpdate:    &User{Id: "user1", TenantId: "tenant1", Email: "user@example.com", Name: "Original Name"},
			update:      &User{Id: "user1", TenantId: "tenant1", Name: "Updated Name"},
			expectError: false,
		},
	}

	store, client := setupStore(t, &User{})
	defer deleteTable(t, client)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cleanupTable(t, client)
			tt.setup(store)

			assert.Success(t, store.Create(context.Background(), tt.toUpdate))
			ge := store.Update(context.Background(), tt.toUpdate, tt.update)

			if tt.expectError {
				assert.ErrorType(t, ge, constraint.NotSatisfied(nil))
			} else {
				assert.Success(t, ge)
			}
		})
	}
}

func TestConstraintTool_MultiFieldUnique(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(store data.Store)
		operation   func(store data.Store) error
		expectError bool
	}{
		{
			name: "create with same email different tenant succeeds",
			setup: func(store data.Store) {
				account1 := &Account{Id: "account1", Email: "user@example.com", TenantId: "tenant1", Plan: "premium"}
				assert.Success(t, store.Create(context.Background(), account1))
			},
			operation: func(store data.Store) error {
				account2 := &Account{Id: "account2", Email: "user@example.com", TenantId: "tenant2", Plan: "basic"}
				return store.Create(context.Background(), account2)
			},
			expectError: false,
		},
		{
			name: "create with same email same tenant fails",
			setup: func(store data.Store) {
				account1 := &Account{Id: "account1", Email: "user@example.com", TenantId: "tenant1", Plan: "premium"}
				assert.Success(t, store.Create(context.Background(), account1))
			},
			operation: func(store data.Store) error {
				account2 := &Account{Id: "account2", Email: "user@example.com", TenantId: "tenant1", Plan: "basic"}
				return store.Create(context.Background(), account2)
			},
			expectError: true,
		},
		{
			name: "update to different email same tenant succeeds",
			setup: func(store data.Store) {
				account1 := &Account{Id: "account1", Email: "user1@example.com", TenantId: "tenant1", Plan: "premium"}
				assert.Success(t, store.Create(context.Background(), account1))
				account2 := &Account{Id: "account2", Email: "user2@example.com", TenantId: "tenant1", Plan: "basic"}
				assert.Success(t, store.Create(context.Background(), account2))
			},
			operation: func(store data.Store) error {
				account2 := &Account{Id: "account2", Email: "different@example.com", TenantId: "tenant1", Plan: "basic"}
				return store.Update(context.Background(), account2, &User{Id: "account2", TenantId: "tenant1", Email: "different@example.com"})
			},
			expectError: false,
		},
		{
			name: "update to duplicate email same tenant fails",
			setup: func(store data.Store) {
				account1 := &Account{Id: "account1", Email: "user1@example.com", TenantId: "tenant1", Plan: "premium"}
				assert.Success(t, store.Create(context.Background(), account1))
				account2 := &Account{Id: "account2", Email: "user2@example.com", TenantId: "tenant1", Plan: "basic"}
				assert.Success(t, store.Create(context.Background(), account2))
			},
			operation: func(store data.Store) error {
				account2 := &Account{Id: "account2", Email: "user2@example.com", TenantId: "tenant1", Plan: "basic"}
				return store.Update(context.Background(), account2, &User{Id: "account2", TenantId: "tenant1", Email: "user1@example.com"})
			},
			expectError: true,
		},
	}

	store, client := setupStore(t, &Account{})
	defer deleteTable(t, client)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cleanupTable(t, client)
			tt.setup(store)

			ge := tt.operation(store)

			if tt.expectError {
				assert.ErrorType(t, ge, constraint.NotSatisfied(nil))
			} else {
				assert.Success(t, ge)
			}
		})
	}
}
