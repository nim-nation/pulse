import pulse

proc main() =
  let h = newHub()
  discard h.stats()
  h.shutdown()

main()
