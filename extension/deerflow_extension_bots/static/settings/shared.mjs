/** What saving and deleting a Bot share. */

/** The unsaved settings of each Bot, with the version that they were opened with. */
export const editsOf = session => session.own('edits', () => new Map());

/** Saving and deleting exclude each other. `watch` is told when either starts or ends. */
export function oneAtATime() {
  const watchers = [];
  return {
    busy: false,
    watch: watcher => watchers.push(watcher),
    set(busy) {
      this.busy = busy;
      for (const watcher of watchers) watcher();
    },
  };
}
