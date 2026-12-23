# Integrena Architecture: Shared Platform, Single-Tenant and Multi-Tenant Deployments

## 1. Executive summary

Integrena should use **one engineering codebase and shared platform
capabilities**, while supporting independently composed and deployed
application environments.

There are two primary deployment models:

1.  **Dedicated single-tenant Energy deployment**
    -   One customer per deployment.
    -   Energy domain workflows implemented in Python.
    -   Temporal is the workflow orchestration engine.
    -   Dedicated application runtime and data plane.
    -   No unnecessary SaaS `tenant_id` abstraction inside Energy domain
        workflows.
2.  **Shared multi-tenant, multi-application platform**
    -   Multiple customers and applications share platform
        infrastructure.
    -   Tenant context and isolation are enforced at application and
        data-access boundaries.
    -   Platform workflows are tenant-aware where required.
    -   Shared services and infrastructure are used where appropriate.

The recommended architecture is:

> **Build once, compose independently, deploy according to workload and
> isolation requirements.**

This is not two separate products or code forks. It is one platform with
multiple application composition roots and deployment profiles.

------------------------------------------------------------------------

## 2. Architectural principles

### 2.1 Separate three concerns

Keep these concerns distinct:

  -----------------------------------------------------------------------
  Concern                             Responsibility
  ----------------------------------- -----------------------------------
  Platform capabilities               Identity, authorization,
                                      integration, notifications,
                                      observability, audit, scheduling,
                                      storage and common contracts

  Domain applications                 Energy, Logistics, EDI and future
                                      industry applications

  Deployment topology                 Single-tenant dedicated,
                                      multi-tenant shared, or hybrid
                                      deployment
  -----------------------------------------------------------------------

### 2.2 Tenancy is not a universal domain requirement

Tenancy is a deployment and application-boundary concern. It should not
be forced into every domain entity, workflow, repository or service.

For a dedicated Energy deployment: - The deployment itself identifies
the customer boundary. - Energy business entities are consumers, meters,
sites, assets, contracts, invoices and settlements. - These entities do
not need a SaaS tenant identifier merely because Integrena supports
multi-tenancy elsewhere.

For a shared platform: - Tenant context is required where data,
resources or operations are shared between customers. - Tenant identity
must be derived from authenticated and trusted context. - Tenant-scoped
data access and authorization must be enforced at the boundary.

### 2.3 Reuse capabilities, not business assumptions

Shared packages should provide reusable capabilities and stable
interfaces. They should not impose one application's business model on
another.

For example: - Both Energy and the shared platform can use the same
Identity SDK. - Energy can use dedicated authorization policies. - The
shared platform can use tenant-aware authorization policies. - Both can
use the same notification interface while sending different domain
events.

------------------------------------------------------------------------

## 3. Target architecture

``` text
                         INTEGRЕNA PLATFORM
                                  |
                    +-------------+-------------+
                    |                           |
             Shared capabilities          Domain applications
                    |                           |
       +------------+------------+       +------+------+
       |            |            |       |             |
    Identity    Integration  Observability Energy    Platform
    AuthZ       Notification  Audit        Logistics  EDI
    Storage     Scheduling    Contracts    ...        ...
                    |
             Deployment composition
                    |
          +---------+----------------+
          |                          |
   Dedicated Energy             Shared Platform
      deployment                deployment
   Single tenant                Multi-tenant
```

The architecture should follow: - Domain-Driven Design (DDD) for domain
boundaries. - Hexagonal Architecture (Ports and Adapters) for
infrastructure independence. - A modular platform kernel for reusable
capabilities. - Separate composition roots for each application
deployment. - Explicit deployment profiles for isolation and
infrastructure choices.

------------------------------------------------------------------------

## 4. One codebase, multiple composition roots

The same packages can be composed differently.

### 4.1 Energy composition

``` text
Energy deployment
|
+-- Energy API (Python)
+-- Energy domain and application services
+-- Energy Temporal workers (Python)
+-- Energy database adapters
+-- Energy messaging adapters
+-- Dedicated PostgreSQL
+-- Dedicated Temporal namespace / cluster as required
+-- Dedicated Kafka or equivalent messaging infrastructure
+-- Dedicated analytical storage and object storage
```

Energy business workflows remain pure Python domain orchestration,
backed by Temporal.

### 4.2 Shared platform composition

``` text
Shared platform deployment
|
+-- Platform API
+-- Tenant management and application registry
+-- Shared platform services
+-- Tenant-aware application services
+-- Shared Temporal workers
+-- Shared PostgreSQL or partitioned data stores
+-- Shared messaging infrastructure
+-- Shared object storage with tenant isolation
```

The shared platform establishes tenant context at trusted boundaries and
passes it explicitly to operations that need it.

### 4.3 Do not create two implementations

Avoid: - Separate copies of Identity. - Separate copies of integration
infrastructure. - Separate copies of notification infrastructure. -
Separate copies of observability libraries. - Forked Energy
implementations for each customer.

Instead, share stable packages and deploy the applications
independently.

------------------------------------------------------------------------

## 5. Recommended repository structure

A monorepo is a practical starting point for shared engineering,
coordinated changes and architecture enforcement. It does not mean every
module must be one service or one deployment.

``` text
integrena/
|
+-- apps/
|   |
|   +-- energy/
|   |   +-- api/
|   |   |   +-- routes/
|   |   |   +-- dependencies/
|   |   |   +-- main.py
|   |   |
|   |   +-- domain/
|   |   |   +-- assets/
|   |   |   +-- meters/
|   |   |   +-- consumers/
|   |   |   +-- billing/
|   |   |   +-- generation/
|   |   |   +-- settlement/
|   |   |
|   |   +-- application/
|   |   |   +-- services/
|   |   |   +-- commands/
|   |   |   +-- queries/
|   |   |
|   |   +-- workflows/
|   |   |   +-- meter_workflows.py
|   |   |   +-- billing_workflows.py
|   |   |   +-- asset_workflows.py
|   |   |   +-- settlement_workflows.py
|   |   |
|   |   +-- activities/
|   |   |   +-- meter_activities.py
|   |   |   +-- billing_activities.py
|   |   |   +-- asset_activities.py
|   |   |
|   |   +-- infrastructure/
|   |       +-- persistence/
|   |       +-- messaging/
|   |       +-- external_systems/
|   |
|   +-- platform/
|   |   +-- api/
|   |   +-- tenant_management/
|   |   +-- application_registry/
|   |   +-- workflow_runtime/
|   |
|   +-- logistics/
|   +-- edi/
|
+-- packages/
|   +-- kernel/
|   |   +-- contracts/
|   |   +-- errors/
|   |   +-- events/
|   |   +-- primitives/
|   |
|   +-- identity/
|   +-- authorization/
|   +-- integration/
|   +-- notification/
|   +-- observability/
|   +-- audit/
|   +-- scheduling/
|   +-- storage/
|   +-- temporal/
|   +-- database/
|   +-- platform_sdk/
|
+-- contracts/
|   +-- events/
|   +-- api/
|   +-- schemas/
|
+-- deployments/
|   +-- energy/
|   |   +-- api/
|   |   +-- workers/
|   |   +-- infrastructure/
|   |   +-- config/
|   |
|   +-- shared-platform/
|   |   +-- api/
|   |   +-- workers/
|   |   +-- infrastructure/
|   |   +-- config/
|   |
|   +-- local/
|
+-- tests/
|   +-- unit/
|   +-- integration/
|   +-- architecture/
|
+-- pyproject.toml
```

This is a logical structure. Directories can later become separately
packaged Python distributions or independently deployed services where
justified.

### Dependency rules

1.  `packages/` must not import from `apps/`.
2.  Energy must not import from the Platform application.
3.  Platform must not import from Energy.
4.  Domain code must not import concrete infrastructure implementations.
5.  Application services depend on ports/interfaces.
6.  Deployment composition roots provide concrete adapters.
7.  Shared packages must not contain customer-specific business rules.

Use architecture tests, such as `import-linter`, to enforce these rules.

------------------------------------------------------------------------

## 6. Tenancy and domain code

### 6.1 Avoid tenant conditionals in Energy workflows

Do not write:

``` python
class BillingWorkflow:
    async def run(self, tenant_id, invoice_id):
        if tenant_id:
            # shared tenant behavior
            ...
        else:
            # dedicated behavior
            ...
```

This mixes deployment concerns with domain behavior and creates
unnecessary branches.

### 6.2 Energy application service

Energy has no SaaS tenant parameter:

``` python
class GenerateEnergyBill:
    def __init__(self, billing_service):
        self.billing_service = billing_service

    async def execute(self, consumer_id, billing_period):
        return await self.billing_service.generate(
            consumer_id=consumer_id,
            billing_period=billing_period,
        )
```

The deployment boundary identifies the customer environment.

### 6.3 Multi-tenant platform application service

The shared platform establishes tenant scope at the boundary:

``` python
from dataclasses import dataclass


@dataclass(frozen=True)
class ExecutionContext:
    tenant_id: str
    organization_id: str
    actor_id: str | None
    correlation_id: str


class GeneratePlatformBill:
    def __init__(self, billing_service):
        self.billing_service = billing_service

    async def execute(self, context, invoice_id):
        return await self.billing_service.generate(
            invoice_id=invoice_id,
            scope=context.tenant_id,
        )
```

This is illustrative. The actual tenant scope should be a trusted,
validated authorization/data-access object rather than an unchecked
string.

### 6.4 Use ports and deployment-specific adapters

``` text
Application service
       |
       v
Repository / service port
       |
       +---- Dedicated Energy adapter
       |
       +---- Tenant-aware shared-platform adapter
```

Share domain calculations only when the business semantics are genuinely
identical. Do not force unrelated Energy and platform workflows into one
generic abstraction.

If a business operation genuinely needs tenant identity as part of its
business meaning, pass it explicitly. The rule is to avoid tenant
context as accidental infrastructure plumbing.

------------------------------------------------------------------------

## 7. Temporal architecture

Energy workflows should use the Temporal Python SDK.

Temporal Workflows must be deterministic. External API calls, database
writes, file operations and other side effects belong in Activities.
Workflow code orchestrates those Activities and handles durable state,
retries, timers and signals.

### 7.1 Dedicated Energy deployment

``` text
Energy Customer A
|
+-- Energy API
|
+-- Energy Temporal workers
|   +-- MeterWorkflow
|   +-- BillingWorkflow
|   +-- AssetWorkflow
|   +-- SettlementWorkflow
|
+-- Temporal namespace: energy-a
+-- PostgreSQL: energy-a
+-- Kafka: energy-a
+-- ClickHouse: energy-a
+-- Object storage: energy-a
```

Another customer receives an independent deployment:

``` text
Energy Customer B
|
+-- Energy API
+-- Energy Temporal workers
+-- Temporal namespace: energy-b
+-- PostgreSQL: energy-b
+-- Kafka: energy-b
+-- ClickHouse: energy-b
+-- Object storage: energy-b
```

Both deployments run the same versioned Energy application code.
Configuration and infrastructure endpoints differ.

A dedicated Temporal Namespace is a useful logical boundary, but it does
not by itself make an application single-tenant. A namespace can be
shared by multiple applications or teams. Use a dedicated Temporal
cluster when security, compliance, operational ownership or availability
requirements justify it.

### 7.2 Shared multi-tenant platform

``` text
Shared Platform
|
+-- Platform API
|
+-- Temporal workers
|   +-- IntegrationWorkflow
|   +-- NotificationWorkflow
|   +-- SyncWorkflow
|   +-- PlatformAutomationWorkflow
|
+-- Temporal namespace: platform
+-- Shared PostgreSQL or partitioned stores
+-- Shared Kafka
+-- Shared object storage
|
+-- Tenant A
+-- Tenant B
+-- Tenant C
+-- Tenant D
```

Shared workflows receive tenant context where required.

Example workload-oriented Task Queues:

``` text
Energy:
    energy-meter
    energy-billing
    energy-assets
    energy-settlement

Shared platform:
    platform-integration
    platform-notification
    platform-automation
```

Do not create a Task Queue for every workflow type by default. Group
workloads according to scaling, isolation, resource and operational
requirements.

### 7.3 Temporal engineering requirements

-   Keep Workflow code deterministic.
-   Put I/O and side effects in Activities.
-   Use stable, versioned Workflow and Activity contracts.
-   Design idempotent Activities.
-   Use appropriate retry policies and timeouts.
-   Plan for long-running executions during deployments.
-   Use Temporal Worker Versioning or compatible workflow-versioning
    techniques where appropriate.
-   Test replay and backward compatibility before releasing changes.
-   Separate Task Queues where workload isolation or independent scaling
    is useful.

------------------------------------------------------------------------

## 8. Shared platform capabilities

The following capabilities should be reusable packages or services with
stable contracts.

  -----------------------------------------------------------------------
  Capability              Energy deployment       Shared platform
  ----------------------- ----------------------- -----------------------
  Identity                Shared implementation   Shared implementation

  Authentication          Zitadel                 Zitadel

  Authorization           Energy-specific         Tenant-aware RBAC
                          policies                

  Integration             Shared connector        Shared connector
                          libraries               libraries

  Notification            Shared                  Shared
                          interface/service       interface/service

  Observability           Shared SDK              Shared SDK

  Audit                   Shared contracts and    Shared contracts and
                          tooling                 tooling

  Temporal adapter        Shared library          Shared library

  Database                Dedicated data plane    Shared or partitioned

  Business workflows      Energy-specific         Platform-specific
  -----------------------------------------------------------------------

### Identity example

``` text
packages/identity/
|
+-- domain/
|   +-- identity.py
|   +-- principal.py
|   +-- identity_provider.py
|
+-- application/
|   +-- authenticate.py
|   +-- resolve_principal.py
|   +-- provision_identity.py
|
+-- adapters/
|   +-- zitadel/
|       +-- node/
|       +-- python/
|
+-- contracts/
```

Both deployments use the same identity integration and contracts. Their
authorization policies and resource scopes can differ.

Do not create separate Identity implementations merely because one
deployment is single-tenant and another is multi-tenant.

------------------------------------------------------------------------

## 9. Shared code does not mean shared runtime

  Layer                             Reuse strategy
  --------------------------------- ------------------------------------
  Contracts                         Shared
  Domain primitives                 Shared only where genuinely common
  Identity SDK                      Shared
  Integration SDK                   Shared
  Notification SDK                  Shared
  Observability SDK                 Shared
  Temporal infrastructure adapter   Shared
  Energy workflows                  Energy application only
  Platform workflows                Platform application only
  Energy database model             Energy application only
  Platform database model           Platform application only
  Deployment configuration          Separate

The shared packages should be infrastructure and capability libraries,
not a place to accumulate all business logic.

------------------------------------------------------------------------

## 10. Control plane and data planes

A particularly important design decision is to manage dedicated Energy
deployments through a common Integrena Control Plane.

The Control Plane provisions and manages deployments. It should not
execute customer Energy business workflows.

### Control Plane responsibilities

-   Customer and deployment registry.
-   Deployment provisioning and lifecycle management.
-   Application and version registry.
-   Configuration management.
-   Secrets references and rotation orchestration.
-   Infrastructure health.
-   Release and upgrade management.
-   Centralized deployment observability.
-   Entitlements and subscription configuration.

### Data Plane responsibilities

-   Energy APIs and business services.
-   Energy Temporal workers and workflows.
-   Customer business databases.
-   Customer messaging infrastructure.
-   Customer analytical stores.
-   Customer object storage.
-   Customer integrations and business data.

``` text
                 INTEGRЕNA CONTROL PLANE
                 (Shared management layer)
                           |
          +----------------+----------------+
          |                |                |
          v                v                v
      Energy A          Energy B       Shared Platform
      Data Plane        Data Plane       Data Plane
          |                |                |
      Dedicated         Dedicated         Shared
      API/Workers       API/Workers       API/Workers
      Database          Database         Tenant-aware DB
      Temporal          Temporal         Temporal
      Messaging         Messaging        Messaging
```

The Control Plane should have tightly controlled access to data-plane
management interfaces. Avoid making it a backdoor for unrestricted
customer data access.

### Provisioning flow

1.  Customer purchases an Energy deployment.
2.  Control Plane creates a deployment record.
3.  Infrastructure is provisioned.
4.  Energy application images are deployed.
5.  Temporal, databases, messaging and storage are configured.
6.  Deployment registers its health and version.
7.  Control Plane monitors health and manages upgrades.

This creates a repeatable operating model for many dedicated customers.

------------------------------------------------------------------------

## 11. Deployment and release strategy

One repository does not imply one release or one runtime.

Use separate application artifacts and release lifecycles.

  -----------------------------------------------------------------------
  Capability              Energy                  Shared platform
  ----------------------- ----------------------- -----------------------
  Build artifact          Energy application      Platform application
                          image                   image

  Python packages         Shared + Energy         Shared + Platform

  Database migrations     Energy migrations       Platform migrations

  Temporal workers        Energy workers          Platform workers

  Infrastructure          Dedicated stack         Shared stack

  Configuration           Energy deployment       Platform deployment
                          config                  config

  Release                 Independent             Independent
  -----------------------------------------------------------------------

### CI/CD flow

``` text
                  Git repository
                        |
                        v
                  CI / Build
                        |
             +----------+----------+
             |                     |
             v                     v
       Energy images          Platform images
             |                     |
             v                     v
       Energy tests           Platform tests
             |                     |
             v                     v
       Energy release         Platform release
             |                     |
             v                     v
     Customer deployments    Shared deployment
```

A shared package change should trigger relevant downstream tests. An
Energy-only domain change should not require a Platform release.

### Temporal compatibility

Existing Temporal Workflow executions can outlive application
deployments. Workflow code changes must account for historical execution
replay and compatibility.

Use: - Workflow versioning or Worker Versioning where appropriate. -
Backward-compatible Activity and payload changes. - Replay tests. -
Controlled worker rollout. - Explicit deprecation plans for old Workflow
versions.

------------------------------------------------------------------------

## 12. Architecture rules and automated enforcement

A monorepo needs enforceable boundaries, not just folder conventions.

Recommended rules:

1.  `packages/` cannot import from `apps/`.
2.  Energy cannot import from Platform.
3.  Platform cannot import from Energy.
4.  Domain code cannot import concrete infrastructure implementations.
5.  Application services depend on ports/interfaces.
6.  Deployment roots provide adapters.
7.  Shared packages cannot contain customer-specific business rules.
8.  Tenant context must be established by trusted authentication and
    authorization boundaries.
9.  Dedicated Energy deployments must not depend on shared-platform
    runtime availability for normal business execution.
10. Cross-domain communication must use versioned contracts or
    explicitly defined interfaces.

Use `import-linter` and architecture tests to enforce Python dependency
rules.

Also establish: - Unit tests for domain behavior. - Integration tests
for adapters. - Contract tests for shared packages. - Deployment
composition tests. - Tenant-isolation tests for shared services. -
Temporal Workflow replay tests.

------------------------------------------------------------------------

## 13. Recommended technology choices

These are architectural defaults, not mandatory dependencies for every
deployment.

  Area                          Suggested technology
  ----------------------------- ---------------------------------------------------------
  Energy domain and workflows   Python
  Workflow orchestration        Temporal Python SDK
  Identity provider             Zitadel
  API layer                     FastAPI or another established Python API framework
  Transactional database        PostgreSQL
  Event streaming               Kafka or Redpanda
  Analytical database           ClickHouse
  Object storage                S3-compatible storage
  Cache                         Redis
  Observability                 OpenTelemetry, Prometheus and Grafana
  Architecture enforcement      import-linter
  Deployment                    Containers and Kubernetes where operationally justified
  Infrastructure provisioning   Terraform or an equivalent IaC tool

Do not deploy every infrastructure component for every customer by
default. Define deployment tiers based on workload, scale, availability,
compliance and cost.

------------------------------------------------------------------------

## 14. Common architectural mistakes to avoid

### Mistake 1: Adding `tenant_id` to everything

This spreads multi-tenant assumptions into applications that do not need
them.

**Better:** Enforce tenant context at shared application and data
boundaries.

### Mistake 2: Building a universal workflow engine

Energy workflows have different domain semantics from integration and
notification workflows.

**Better:** Keep domain workflows in their owning application. Share
Temporal infrastructure adapters and operational tooling.

### Mistake 3: Making Energy depend on the Platform application

A dedicated Energy deployment should continue operating even if the
shared Platform application is unavailable, subject to its explicitly
required external dependencies.

**Better:** Depend on versioned contracts and reusable packages.

### Mistake 4: Forking Energy for every customer

This creates release divergence and expensive maintenance.

**Better:** Use the same versioned Energy application artifacts with
customer-specific deployment configuration.

### Mistake 5: Assuming a dedicated Temporal Namespace guarantees single tenancy

A namespace is a logical Temporal boundary, not an automatic guarantee
of a dedicated application deployment.

**Better:** Decide explicitly whether namespace, cluster, workers and
supporting infrastructure need dedicated isolation.

### Mistake 6: Sharing databases just to maximize reuse

A common database model can create unwanted coupling and isolation
problems.

**Better:** Reuse database libraries, migrations tooling and repository
interfaces while keeping application schemas and data ownership
separate.

------------------------------------------------------------------------

## 15. Implementation roadmap

### Phase 1: Establish architectural boundaries

-   Create the monorepo structure.
-   Define package ownership.
-   Establish dependency rules.
-   Define shared contracts and versioning.
-   Create Energy and Platform composition roots.

### Phase 2: Build the shared platform kernel

Start with: - Identity and Zitadel integration. - Authorization
interfaces. - Observability. - Audit. - Notification. - Integration
SDK. - Storage abstractions. - Temporal infrastructure adapter.

Avoid building a large generic framework before real applications need
it.

### Phase 3: Build the Energy deployment profile

-   Implement Energy domain modules in Python.
-   Implement Energy application services.
-   Implement Temporal Workflows and Activities.
-   Use dedicated database and infrastructure adapters.
-   Create a reproducible single-customer deployment.

### Phase 4: Build the shared multi-tenant profile

-   Implement trusted tenant context resolution.
-   Add tenant-aware authorization.
-   Implement tenant-scoped data access.
-   Build shared platform workflows.
-   Add isolation and cross-tenant security tests.

### Phase 5: Build the Control Plane

-   Deployment registry.
-   Provisioning automation.
-   Version and configuration management.
-   Health monitoring.
-   Upgrade orchestration.

### Phase 6: Production hardening

-   Independent releases.
-   Workflow compatibility and replay testing.
-   Disaster recovery.
-   Backup and restore.
-   Tenant isolation verification.
-   Dedicated deployment lifecycle automation.
-   Operational cost and scaling controls.

------------------------------------------------------------------------

## 16. Final architectural decisions

  Decision                     Recommendation
  ---------------------------- -------------------------------------------
  Repository                   Monorepo initially
  Architecture                 DDD + Hexagonal
  Shared platform              Modular platform kernel
  Energy language              Python
  Energy orchestration         Temporal Python SDK
  Energy tenancy               Dedicated single-tenant deployment
  Multi-app platform           Tenant-aware shared runtime
  Identity                     Zitadel
  Contracts                    Versioned APIs and events
  Control Plane                Shared
  Energy Data Plane            Dedicated per customer
  Shared Platform Data Plane   Shared, with enforced tenant isolation
  CI/CD                        Independent application releases
  Infrastructure               Independently configurable per deployment

## 17. Architectural principle to preserve

> **Build once, compose independently, deploy according to workload and
> isolation requirements.**
>
> Platform capabilities are reusable. Domain applications own their
> business logic. Deployment topology determines tenancy and
> infrastructure isolation, not the domain code.

The Energy application must remain a first-class application with its
own domain model, Python workflows, Temporal runtime and dedicated
deployment profile.

The multi-tenant platform must remain a first-class application with its
own tenant-aware runtime and shared infrastructure.

Both should benefit from the same Integrena engineering ecosystem
without one dictating the architecture of the other.

------------------------------------------------------------------------

## References

-   [Temporal Python SDK](https://docs.temporal.io/develop/python)
-   [Temporal Workflow determinism](https://docs.temporal.io/workflows)
-   [Temporal Namespaces](https://docs.temporal.io/namespaces)
-   [Temporal Worker
    Versioning](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning)
-   [AWS SaaS Tenant Isolation
    Strategies](https://docs.aws.amazon.com/whitepapers/latest/saas-architecture-fundamentals/tenant-isolation.html)
-   [AWS SaaS
    Lens](https://docs.aws.amazon.com/wellarchitected/latest/saas-lens/saas-lens.html)
-   [Zitadel Documentation](https://zitadel.com/docs)
-   [Import Linter](https://import-linter.readthedocs.io/)
