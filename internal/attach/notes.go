package attach

// BunkerInlineLimit is the most text, in bytes, a document of a turn that
// reaches the caller's Bunker has in the prompt; a longer one is listed in
// a note block, and the model reads it from the Bunker. The text is the
// same on every turn, so the decision is too, and the prompt's cached
// prefix holds.
const BunkerInlineLimit = 20000
