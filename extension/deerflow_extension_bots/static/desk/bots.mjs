/** One Bot in the list of the desk. */
export const nameOf = bot => bot.display_name || bot.bot;
export const identityOf = ({bot, route}) => ({bot, route});
export const keyOf = ({bot, route}) => JSON.stringify([bot, route]);
export const latestOf = (bots, bot) => bots.find(entry => keyOf(entry) === keyOf(bot));
