
CREATE EXTENSION fuzzystrmatch;

DROP TABLE IF EXISTS days;
CREATE TABLE days (
	day DATE CONSTRAINT pk_days PRIMARY KEY
	);

-- Populate days table with initial values from 2001 to 31/12/2099
INSERT INTO days select to_date('20000101', 'YYYYMMDD') +
 s.a from generate_series(0,36524) as s(a);
 
 ALTER TABLE days OWNER TO ws;
 
-- Reports

DROP SEQUENCE IF EXISTS reports_seq;
CREATE SEQUENCE reports_seq START 1;
ALTER SEQUENCE reports_seq OWNER TO ws;

DROP TABLE IF EXISTS reports CASCADE;
CREATE TABLE reports (
	r_id INTEGER DEFAULT NEXTVAL('reports_seq') CONSTRAINT prikey_reports PRIMARY KEY,	/* RSS (guid) */
	p_id INTEGER,
	project_name text,
	ident char(36),							/* Report identifier used to access the report */
	item_type text,							/* Video || Photo || Rich */				
	url text,								/* RSS, Article (URL) */
	html text,								/* HTML for embedded data */
	thumb_url text,
	data_url text,							/* url of geoJSON file containing data || parameters to retrieve live version of that data */
	live boolean,							/* Set true if the data is live */
	title text,								/* RSS, Article */
	category text,							/* Article (section) */
	description text,						/* RSS, Article */		
	the_geom geometry,						/* Polygon covered by report */
	start_time TIMESTAMP WITH TIME ZONE,	/* Date of last survey that collected data for this report */
	end_time TIMESTAMP WITH TIME ZONE,		/* Date of last survey that collected data for this report */
	pub_date TIMESTAMP WITH TIME ZONE,		/* Article (Modified Time) */
	author text,							/* Article */
	country text,
	region text,
	district text,
	community text,
	tags text,								/* Article TODO convert to hstore */
	width integer,							/* Width of Item */
	height integer,							/* Height of Item */
	t_width integer,						/* Thumbnail width */
	t_height integer,						/* Thumbnail height */ 
	_lock TIMESTAMP							/* used for optimistic locking */
	);
ALTER TABLE reports OWNER TO ws;

-- Change history

DROP SEQUENCE IF EXISTS change_history_seq;
CREATE SEQUENCE change_history_seq START 1;
ALTER SEQUENCE change_history_seq OWNER TO ws;

DROP SEQUENCE IF EXISTS changeset_seq;
CREATE SEQUENCE changeset_seq START 1;
ALTER SEQUENCE changeset_seq OWNER TO ws;

DROP TABLE IF EXISTS changeset CASCADE;
CREATE TABLE changeset (
	id INTEGER DEFAULT NEXTVAL('changeset_seq') CONSTRAINT pk_changeset PRIMARY KEY,
	s_id INTEGER,
  	user_name text,		/* User making change */
  	change_reason text,
  	description text,
  	reversed boolean default false,
  	reversed_by_user text,
	changed_ts TIMESTAMP WITH TIME ZONE
	);
ALTER TABLE changeset OWNER TO ws;

DROP TABLE IF EXISTS change_history;
CREATE TABLE change_history (
	id INTEGER DEFAULT NEXTVAL('change_history_seq') CONSTRAINT pk_change_history PRIMARY KEY,
	c_id INTEGER REFERENCES changeset(id) ON DELETE CASCADE,		/* Changeset Id */
  	q_id INTEGER,
  	r_id INTEGER,
  	oname text,
  	old_value text,
  	new_value text,
  	qname text,
  	qtype text,
  	tablename text,
  	question_column_name text,
  	option_column_name text
	);
ALTER TABLE change_history OWNER TO ws;

DROP SEQUENCE IF EXISTS sync_seq CASCADE;
CREATE SEQUENCE sync_seq START 1;
ALTER SEQUENCE sync_seq OWNER TO ws;

DROP TABLE IF EXISTS sync CASCADE;
create TABLE sync (
	id INTEGER DEFAULT NEXTVAL('sync_seq') CONSTRAINT pk_sync PRIMARY KEY,
	s_id integer,
	n_id integer,
	prikey integer				-- Primary key of synchronised record
	);
ALTER TABLE sync OWNER TO ws;

DROP SEQUENCE IF EXISTS cat_seq CASCADE;
CREATE SEQUENCE cat_seq START 1;
ALTER SEQUENCE cat_seq OWNER TO ws;

DROP TABLE IF EXISTS case_alert_triggered;
CREATE TABLE case_alert_triggered (
	id integer DEFAULT NEXTVAL('cat_seq') CONSTRAINT pk_cat PRIMARY KEY,
	a_id integer,
	table_name text,
	thread text,
	final_status text,
	alert_sent TIMESTAMP WITH TIME ZONE
	);
ALTER TABLE case_alert_triggered OWNER TO ws;
CREATE UNIQUE INDEX case_alert_triggered_unique ON case_alert_triggered(a_id, table_name, thread);
CREATE INDEX case_alert_triggered_table_thread ON case_alert_triggered(table_name, thread);

DROP SEQUENCE IF EXISTS sct_seq CASCADE;
CREATE SEQUENCE sct_seq START 1;
ALTER SEQUENCE sct_seq OWNER TO ws;

DROP TABLE IF EXISTS server_calc_triggered;
CREATE TABLE server_calc_triggered (
	id integer DEFAULT NEXTVAL('sct_seq') CONSTRAINT pk_sct PRIMARY KEY,
	n_id integer,		-- The notification id
	table_name text,
	question_name text,
	value text,
	thread text,
	updated_value boolean,	  -- the value of the updated flag when this event was triggered
	notification_sent TIMESTAMP WITH TIME ZONE
	);
ALTER TABLE server_calc_triggered OWNER TO ws;
CREATE UNIQUE INDEX server_calc_triggered_unique ON server_calc_triggered(n_id, table_name, question_name, value, thread);

-- The polygons of the map overlays listed in map_overlay (sd)
CREATE SEQUENCE IF NOT EXISTS map_overlay_feature_seq START 1;
ALTER SEQUENCE map_overlay_feature_seq OWNER TO ws;
CREATE TABLE IF NOT EXISTS map_overlay_feature (
	id integer DEFAULT NEXTVAL('map_overlay_feature_seq') CONSTRAINT pk_map_overlay_feature PRIMARY KEY,
	overlay_id integer,
	key text,				-- From the overlay's key property, matched against answers
	label text,				-- From its label property
	properties jsonb,
	the_geom geometry(MultiPolygon, 4326)
	);
ALTER TABLE map_overlay_feature OWNER TO ws;
CREATE INDEX IF NOT EXISTS map_overlay_feature_overlay ON map_overlay_feature(overlay_id);
CREATE INDEX IF NOT EXISTS map_overlay_feature_key ON map_overlay_feature(overlay_id, lower(trim(key)));
CREATE INDEX IF NOT EXISTS map_overlay_feature_geom ON map_overlay_feature USING gist(the_geom);
