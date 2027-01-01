import type { WorkspaceTabDescriptor } from "@/screens/workspace/workspace-tabs-types";
import { buildWorkspaceTabDeepLink } from "@/utils/paseo-deep-link";
import { buildProviderCommand } from "@/utils/provider-command-templates";
import type { WorkspaceCommandContext, WorkspaceCopyOutcome, WorkspaceCopySubject } from "./host";

export interface WorkspaceCopyCommands {
  agentId(agentId: string): Promise<void>;
  terminalId(terminalId: string): Promise<void>;
  resumeCommand(agentId: string): Promise<void>;
  canCopyTabLink(tab: WorkspaceTabDescriptor): boolean;
  tabLink(tab: WorkspaceTabDescriptor): Promise<void>;
  workspacePath(): Promise<void>;
  branchName(): Promise<void>;
}

export function createWorkspaceCopyCommands({
  serverId,
  workspaceId,
  host,
  live,
}: WorkspaceCommandContext): WorkspaceCopyCommands {
  async function copyText(text: string, subject: WorkspaceCopySubject): Promise<void> {
    try {
      await host.clipboard.copy(text);
      host.reportCopy({ kind: "copied", subject });
    } catch {
      host.reportCopy({ kind: "failed" });
    }
  }

  function reportUnavailable(
    subject: Extract<WorkspaceCopyOutcome, { kind: "unavailable" }>["subject"],
  ): void {
    host.reportCopy({ kind: "unavailable", subject });
  }

  function buildTabLink(tab: WorkspaceTabDescriptor): string | null {
    return buildWorkspaceTabDeepLink({
      serverId,
      workspaceId,
      target: tab.target,
      workspaceRoot: live()?.directory ?? null,
    });
  }

  return {
    async agentId(agentId) {
      if (!agentId) {
        return;
      }
      await copyText(agentId, "agentId");
    },
    async terminalId(terminalId) {
      if (!terminalId) {
        return;
      }
      await copyText(terminalId, "terminalId");
    },
    async resumeCommand(agentId) {
      if (!agentId) {
        return;
      }
      const source = host.agents.resumeSource(serverId, agentId);
      if (!source) {
        reportUnavailable("resumeSession");
        return;
      }
      const command = buildProviderCommand({
        provider: source.provider,
        id: "resume",
        sessionId: source.sessionId,
        providers: live()?.providers,
      });
      if (!command) {
        reportUnavailable("resumeCommand");
        return;
      }
      await copyText(command, "resumeCommand");
    },
    canCopyTabLink(tab) {
      return buildTabLink(tab) !== null;
    },
    async tabLink(tab) {
      const link = buildTabLink(tab);
      if (!link) {
        return;
      }
      await copyText(link, "tabLink");
    },
    async workspacePath() {
      const directory = live()?.directory;
      if (!directory) {
        reportUnavailable("workspacePath");
        return;
      }
      await copyText(directory, "workspacePath");
    },
    async branchName() {
      const branchName = live()?.branchName;
      if (!branchName) {
        reportUnavailable("branchName");
        return;
      }
      await copyText(branchName, "branchName");
    },
  };
}
