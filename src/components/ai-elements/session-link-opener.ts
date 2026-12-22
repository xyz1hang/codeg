import { createContext } from "react"

/**
 * Opens the conversation a `codeg://session/<id>` link in a message names.
 *
 * Optional: provided across the workspace tree (workspace chats, assistants
 * page, and panels) so `codeg://session/<id>` links render as clickable buttons
 * that open the target conversation tab; outside a workspace provider tree the
 * link stays an inert badge.
 */
export type SessionLinkOpener = (conversationId: number) => void

export const SessionLinkOpenerContext = createContext<SessionLinkOpener | null>(
  null
)
