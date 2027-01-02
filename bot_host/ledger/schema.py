"""The tables of control.db, and the steps that bring the ledger of an older release up to them."""
import secrets

OWNER = 'owner'
RESTORES = '''CREATE TABLE IF NOT EXISTS restores(
    bot TEXT PRIMARY KEY, operation TEXT NOT NULL UNIQUE, unit TEXT NOT NULL UNIQUE, epoch INTEGER NOT NULL,
    lost_volume TEXT NOT NULL, claim TEXT, volume TEXT, volume_uid TEXT)'''
VOLUME_IDENTITY = ('claim_uid', 'volume_uid', 'csi_driver', 'csi_handle')
# Every start of an earlier release prepares an INSERT into `personas` before it changes anything. It lacks this SQL function,
# so it ends there, and the function name is its error message. Checkouts from before 6106765 do not and are not stopped.
# A later format that this Host must not open needs a new name.
NEWER_HOST = 'ledger_needs_a_newer_bot_host'


def volume_identity_columns(db):
    """The identity columns that this ledger already has. One that no newer host opened has none."""
    present = {row[1] for row in db.execute('PRAGMA table_info(cloud_units)')}
    return [column for column in VOLUME_IDENTITY if column in present]


def add_volume_identity(db):
    """Migrate the ledger. A volume that was registered by name only keeps an empty identity, and nothing here fills it in."""
    present = volume_identity_columns(db)
    for column in VOLUME_IDENTITY:
        if column not in present:
            db.execute(f'ALTER TABLE cloud_units ADD COLUMN {column} TEXT')


def create(db):
    """Create the tables that are missing. One that exists gets no new column here."""
    db.create_function(NEWER_HOST, 0, lambda: 0)
    # SQLite stores the text of each statement, so the indentation is a part of the schema.
    db.executescript(f'''
            CREATE TABLE IF NOT EXISTS cloud_units(
                bot TEXT PRIMARY KEY, target TEXT NOT NULL, unit TEXT NOT NULL UNIQUE, volume TEXT);
            CREATE TABLE IF NOT EXISTS generations(
                bot TEXT PRIMARY KEY, unit TEXT NOT NULL UNIQUE, issued INTEGER NOT NULL, confirmed INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS profiles(
                bot TEXT PRIMARY KEY, display_name TEXT NOT NULL, instructions TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS personas(
                bot TEXT, revision INTEGER, display_name TEXT NOT NULL, instructions TEXT NOT NULL,
                PRIMARY KEY(bot, revision));
            INSERT INTO personas SELECT bot, 1, display_name, instructions FROM profiles
                WHERE NOT EXISTS (SELECT 1 FROM personas WHERE personas.bot=profiles.bot);
            CREATE TABLE IF NOT EXISTS bots(
                bot TEXT PRIMARY KEY, route TEXT NOT NULL UNIQUE, tail INTEGER DEFAULT 0,
                imported INTEGER DEFAULT 0, ack INTEGER DEFAULT 0,
                CHECK(ack <= imported AND imported <= tail AND imported <= ack+1));
            CREATE TABLE IF NOT EXISTS mail(
                bot TEXT, seq INTEGER, source TEXT, event_id TEXT, text TEXT, run_id TEXT UNIQUE,
                reply TEXT, attempt INTEGER NOT NULL DEFAULT 1, admission_revision INTEGER, shutdown_run TEXT, audience TEXT, failure TEXT,
                PRIMARY KEY(bot, seq), UNIQUE(bot, source, event_id));
            CREATE TABLE IF NOT EXISTS externals(
                route TEXT PRIMARY KEY, bot TEXT NOT NULL, registration_id TEXT NOT NULL, thread TEXT NOT NULL UNIQUE);
            CREATE TABLE IF NOT EXISTS run_personas(
                bot TEXT, seq INTEGER, attempt INTEGER, run_id TEXT NOT NULL, revision INTEGER NOT NULL,
                PRIMARY KEY(bot, seq, attempt));
            CREATE TABLE IF NOT EXISTS orphans(
                bot TEXT, seq INTEGER, attempt INTEGER, run_id TEXT UNIQUE NOT NULL,
                PRIMARY KEY(bot, seq, attempt));
            CREATE TABLE IF NOT EXISTS alarms(
                bot TEXT, event_id TEXT, due REAL, text TEXT, PRIMARY KEY(bot, event_id));
            CREATE INDEX IF NOT EXISTS by_due ON alarms(due);
            CREATE TABLE IF NOT EXISTS crons(
                bot TEXT, name TEXT, expression TEXT NOT NULL, rule TEXT NOT NULL UNIQUE, PRIMARY KEY(bot, name));
            CREATE TABLE IF NOT EXISTS waits(
                bot TEXT, name TEXT, hook TEXT NOT NULL, seconds INTEGER NOT NULL, rule TEXT NOT NULL UNIQUE,
                PRIMARY KEY(bot, name));
            CREATE TABLE IF NOT EXISTS grants(
                bot TEXT, name TEXT, url TEXT NOT NULL, token_file TEXT, PRIMARY KEY(bot, name));
            CREATE TABLE IF NOT EXISTS intents(
                bot TEXT, intent TEXT, seq INTEGER, resource TEXT, content TEXT, state TEXT NOT NULL, detail TEXT,
                PRIMARY KEY(bot, intent));
            CREATE TABLE IF NOT EXISTS owners(account TEXT PRIMARY KEY, token_file TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS snapshots(
                bot TEXT PRIMARY KEY, unit TEXT NOT NULL UNIQUE, bucket TEXT NOT NULL, endpoint TEXT,
                epoch INTEGER, manifest TEXT, tail INTEGER, alarm_rev INTEGER);
            CREATE TABLE IF NOT EXISTS retired_snapshots(
                unit TEXT PRIMARY KEY, bucket TEXT NOT NULL, endpoint TEXT, retired REAL NOT NULL, clean REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS retired_registrations(registration_id TEXT PRIMARY KEY, retired REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS naming(key TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS creations(request TEXT PRIMARY KEY, registration_id TEXT NOT NULL, content TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS newer_host BEFORE INSERT ON personas WHEN {NEWER_HOST}() BEGIN SELECT 1; END;
        ''')
    db.execute('INSERT INTO naming SELECT ? WHERE NOT EXISTS (SELECT 1 FROM naming)', (secrets.token_hex(32),))


def migrate(db, transaction, owned):
    """Add what an older ledger lacks, in this order. ValueError: its Bots belong to the other mode, and the later steps did not run."""
    db.execute(RESTORES)
    add_volume_identity(db)
    if not any(row['name'] == 'attempt' for row in db.execute('PRAGMA table_info(mail)')):
        db.execute('ALTER TABLE mail ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0')
    if not any(row['name'] == 'admission_revision' for row in db.execute('PRAGMA table_info(mail)')):
        db.execute('ALTER TABLE mail ADD COLUMN admission_revision INTEGER')
    if not any(row['name'] == 'shutdown_run' for row in db.execute('PRAGMA table_info(mail)')):
        db.execute('ALTER TABLE mail ADD COLUMN shutdown_run TEXT')
    if not any(row['name'] == 'audience' for row in db.execute('PRAGMA table_info(mail)')):
        with transaction():  # both or neither: a row without an audience is never the owner's
            db.execute('ALTER TABLE mail ADD COLUMN audience TEXT')
            db.execute('UPDATE mail SET audience=?', (OWNER,))  # until now a Bot had the route of its owner only
    if not any(row['name'] == 'failure' for row in db.execute('PRAGMA table_info(mail)')):
        db.execute('ALTER TABLE mail ADD COLUMN failure TEXT')
    if not any(row['name'] == 'deleting' for row in db.execute('PRAGMA table_info(bots)')):
        db.execute('ALTER TABLE bots ADD COLUMN deleting INTEGER NOT NULL DEFAULT 0')
        db.execute('VACUUM')  # rows deleted before secure_delete was on are still in free pages
    if not any(row['name'] == 'boot' for row in db.execute('PRAGMA table_info(bots)')):
        db.execute('ALTER TABLE bots ADD COLUMN boot TEXT')
    if not any(row['name'] == 'policy' for row in db.execute('PRAGMA table_info(profiles)')):
        db.execute('ALTER TABLE profiles ADD COLUMN policy TEXT')
    if not any(row['name'] == 'version' for row in db.execute('PRAGMA table_info(profiles)')):
        db.execute('ALTER TABLE profiles ADD COLUMN version TEXT')
    if not any(row['name'] == 'account' for row in db.execute('PRAGMA table_info(bots)')):
        db.execute('ALTER TABLE bots ADD COLUMN account TEXT')
    if db.execute('SELECT 1 FROM bots WHERE (account IS NOT NULL) != ?', (owned,)).fetchone():
        raise ValueError('registered Bots belong to the other mode: use a separate state directory for owner mode')
    if not any(row['name'] == 'registration_id' for row in db.execute('PRAGMA table_info(bots)')):
        db.execute('ALTER TABLE bots ADD COLUMN registration_id TEXT')
    db.execute('''CREATE TRIGGER IF NOT EXISTS immutable_registration BEFORE UPDATE OF registration_id ON bots
                           WHEN OLD.registration_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'registration_id is immutable'); END''')
    for row in db.execute('SELECT bot FROM bots WHERE registration_id IS NULL').fetchall():
        db.execute('UPDATE bots SET registration_id=? WHERE bot=?', (secrets.token_hex(32), row['bot']))
    if not any(row['name'] == 'alarm_rev' for row in db.execute('PRAGMA table_info(bots)')):
        db.execute('ALTER TABLE bots ADD COLUMN alarm_rev INTEGER NOT NULL DEFAULT 0')
    if not any(row['name'] == 'policy' for row in db.execute('PRAGMA table_info(grants)')):
        db.execute("ALTER TABLE grants ADD COLUMN policy TEXT NOT NULL DEFAULT 'auto'")
    intent_cols = {row['name'] for row in db.execute('PRAGMA table_info(intents)')}
    for column, ddl in (('created_at', 'REAL'), ('decided_at', 'REAL'), ('decided_by', 'TEXT')):
        if column not in intent_cols:
            db.execute(f'ALTER TABLE intents ADD COLUMN {column} {ddl}')
    if not any(row['name'] == 'mode' for row in db.execute('PRAGMA table_info(crons)')):
        db.execute("ALTER TABLE crons ADD COLUMN mode TEXT NOT NULL DEFAULT 'normal'")
    if not any(row['name'] == 'mode' for row in db.execute('PRAGMA table_info(alarms)')):
        db.execute("ALTER TABLE alarms ADD COLUMN mode TEXT NOT NULL DEFAULT 'normal'")
    if not any(row['name'] == 'mode' for row in db.execute('PRAGMA table_info(mail)')):
        db.execute("ALTER TABLE mail ADD COLUMN mode TEXT NOT NULL DEFAULT 'normal'")
    db.execute('''CREATE TABLE IF NOT EXISTS connectors(
        bot TEXT, name TEXT, base_url TEXT NOT NULL, token_file TEXT,
        read_prefixes TEXT NOT NULL, write_prefixes TEXT NOT NULL,
        policy TEXT NOT NULL DEFAULT 'ask', PRIMARY KEY(bot, name))''')
