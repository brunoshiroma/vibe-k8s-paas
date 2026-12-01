package domain

import "time"

type Organization struct { ID, Name string }
type Project struct { ID, OrganizationID, Name, Namespace string }
type Cluster struct {
	ID, OrganizationID, Name, Provider, Status string
	CreatedAt time.Time
}
type Job struct {
	ID, OrganizationID, Type, Status, Progress string
	CreatedAt time.Time
}
