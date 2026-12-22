import { render, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { NextIntlClientProvider } from "next-intl"
import { afterEach, describe, expect, it, vi } from "vitest"

const api = vi.hoisted(() => ({
  personalAgentConversationTarget: vi.fn(),
}))
const nav = vi.hoisted(() => ({
  openConversations: vi.fn(),
  openTab: vi.fn(),
}))
vi.mock("@/lib/api", () => api)
vi.mock("sonner", () => ({ toast: { error: vi.fn() } }))
vi.mock("@/contexts/workbench-route-context", () => ({
  useWorkbenchRoute: () => ({ openConversations: nav.openConversations }),
  useOptionalWorkbenchRoute: () => ({ isConversations: true }),
}))
vi.mock("@/contexts/tab-context", () => ({
  useTabActions: () => ({ openTab: nav.openTab }),
}))
vi.mock("@/components/ai-elements/link-safety", () => ({
  openExternalTab: vi.fn(),
  openLinkWithSafety: vi.fn(),
  parseLocalFileTarget: () => null,
  useStreamdownLinkSafety: () => ({ enabled: false }),
}))

import en from "@/i18n/messages/en.json"
import { MarkdownLink } from "@/components/ai-elements/markdown-link"
import { WorkspaceSessionLinkProvider } from "./workspace-providers"

afterEach(() => vi.clearAllMocks())

describe("WorkspaceSessionLinkProvider", () => {
  it("makes codeg://session links clickable inside workspace chats", async () => {
    api.personalAgentConversationTarget.mockResolvedValue({
      conversation_id: 42,
      folder_id: 7,
      agent_type: "antigravity",
      title: "Successor session",
    })

    render(
      <NextIntlClientProvider locale="en" messages={en}>
        <WorkspaceSessionLinkProvider>
          <MarkdownLink href="codeg://session/42">
            Successor session
          </MarkdownLink>
        </WorkspaceSessionLinkProvider>
      </NextIntlClientProvider>
    )

    const button = screen.getByRole("button", { name: /Successor session/ })
    expect(button).toHaveAttribute("data-session-link", "42")

    await userEvent.click(button)
    expect(api.personalAgentConversationTarget).toHaveBeenCalledWith(42)
    await waitFor(() =>
      expect(nav.openTab).toHaveBeenCalledWith(
        7,
        42,
        "antigravity",
        false,
        "Successor session"
      )
    )
    expect(nav.openConversations).toHaveBeenCalled()
  })
})
