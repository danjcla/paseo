import {
  AGENT_ID_MATCH_PREFIX,
  compareMatchClasses,
  matchAgentIdQuery,
  textFieldsMatchClass,
  type MatchClass,
} from "./text-match.js";

export interface ArchivedWorkspaceMatch<TAgent> {
  /** How closely the workspace matched, through its names or its closest agent. */
  matchClass: MatchClass;
  /** Agents matched together with the names, closest first. Empty when the names matched without an ID hit. */
  agents: TAgent[];
}

/**
 * Matches an archived workspace by the names people recall, as agent history search does: the
 * workspace's own names, those together with one agent's title, or a strict agent-ID
 * prefix/substring. Null when it does not match.
 *
 * The host filters its archive with this and the app ranks the archive it holds with it, so a
 * row the app shows on a keystroke is one the host would also return.
 */
export function matchArchivedWorkspace<
  TAgent extends { id?: string; title?: string | null },
>(input: {
  query: string;
  /** The workspace's display name, project name and branch. */
  names: readonly string[];
  /** Most relevant first. A tie keeps this order. */
  agents: readonly TAgent[];
}): ArchivedWorkspaceMatch<TAgent> | null {
  const classOf = (fields: string[]) =>
    textFieldsMatchClass(input.query, fields, { typoTolerant: true });
  const names = [...input.names];
  const idMatched: { agent: TAgent; rank: number; matchClass: MatchClass }[] = [];
  for (const agent of input.agents) {
    if (!agent.id) continue;
    const rank = matchAgentIdQuery(input.query, agent.id);
    if (rank !== null) {
      idMatched.push({
        agent,
        rank,
        matchClass: rank === AGENT_ID_MATCH_PREFIX ? "word" : "inside-word",
      });
    }
  }
  idMatched.sort((left, right) => left.rank - right.rank);
  const idMatchedAgents = idMatched.map((each) => each.agent);
  const own = classOf(names);
  if (own) {
    const matchClass =
      idMatched.length > 0 && compareMatchClasses(idMatched[0].matchClass, own) < 0
        ? idMatched[0].matchClass
        : own;
    return { matchClass, agents: idMatchedAgents };
  }
  const textMatched: { agent: TAgent; matchClass: MatchClass }[] = [];
  for (const agent of input.agents) {
    const matchClass = classOf([...names, agent.title ?? ""]);
    if (matchClass) textMatched.push({ agent, matchClass });
  }
  if (idMatched.length === 0 && textMatched.length === 0) return null;
  textMatched.sort((left, right) => compareMatchClasses(left.matchClass, right.matchClass));
  const seen = new Set(idMatchedAgents);
  const agents = [
    ...idMatchedAgents,
    ...textMatched.map((each) => each.agent).filter((agent) => !seen.has(agent)),
  ];
  let bestClass: MatchClass;
  if (idMatched.length > 0 && textMatched.length > 0) {
    bestClass =
      compareMatchClasses(idMatched[0].matchClass, textMatched[0].matchClass) <= 0
        ? idMatched[0].matchClass
        : textMatched[0].matchClass;
  } else {
    bestClass = idMatched[0]?.matchClass ?? textMatched[0].matchClass;
  }
  return { matchClass: bestClass, agents };
}
