// Test-only model: projects administered directly, through an organization or by the platform.
import { Namespace, Context } from "@ory/keto-namespace-types"

class User implements Namespace {}

class Platform implements Namespace {
  related: { sys_admins: User[] }
}

class Organization implements Namespace {
  related: { admins: User[] }
}

class Project implements Namespace {
  related: { platform: Platform[]; organization: Organization[]; admins: User[] }
  permits = {
    PROJECT_READ: (ctx: Context): boolean =>
      this.related.admins.includes(ctx.subject) ||
      this.related.organization.traverse((o) => o.related.admins.includes(ctx.subject)) ||
      this.related.platform.traverse((p) => p.related.sys_admins.includes(ctx.subject)),
    PROJECT_UPDATE: (ctx: Context): boolean =>
      this.related.admins.includes(ctx.subject) ||
      this.related.platform.traverse((p) => p.related.sys_admins.includes(ctx.subject)),
  }
}
