#!/bin/sh
deploy_from="version1"

# Get location of database
# From /etc/environment if it is not in this environment, as on a new install, where install.sh has
# only just written it there and sudo does not pass it on.  Without it this would be taken for a
# remote database and the patches would not be applied
if [ -z "$DBHOST" ]; then
	DBHOST=`sed -n 's/^DBHOST=//p' /etc/environment | tr -d '"' | tail -1`
fi
DBHOST=${DBHOST:-127.0.0.1}; export DBHOST
if [ "$DBHOST" = "127.0.0.1" ]
then
        echo "local database"
        PSQL="psql"
else
        echo "remote database"
        PSQL="PGPASSWORD=keycar08 psql -h $DBHOST -U postgres"
fi

# Which Linux this is.  The settings for where its components are, from platform.conf, are
# loaded by platform_setup below, after an Ubuntu server still on Tomcat 9 has been migrated
. ../install/platform.sh
platform_detect || exit 1

if [ $SMAP_FAMILY = "debian" ] && [ ! -d /var/lib/tomcat10 ] && ! systemctl is-enabled tomcat10 2>/dev/null | grep -q "enabled"; then
    if [ -d /var/lib/tomcat9 ] || systemctl is-enabled tomcat9 2>/dev/null | grep -q "enabled"; then
        NEEDS_TOMCAT_UPGRADE=true
    fi
fi

# Migrate Tomcat 9 -> 10 if needed (runs once; subsequent deploys skip this block)
if [ "$NEEDS_TOMCAT_UPGRADE" = "true" ]; then
    echo "=== Migrating Tomcat 9 -> Tomcat 10 ==="

    # Save existing context.xml (JNDI datasource config including passwords)
    if [ -f /etc/tomcat9/context.xml ]; then
        OLD_CONTEXT=/etc/tomcat9/context.xml         # 22.04 apt install
    else
        OLD_CONTEXT=/var/lib/tomcat9/conf/context.xml # 24.04 manual install
    fi
    cp $OLD_CONTEXT /tmp/context.xml.bak

    systemctl stop tomcat9
    systemctl disable tomcat9

    tomcat_download /tmp || exit 1
    mkdir -p /var/lib/tomcat10
    tar -xzf $TOMCAT_TARBALL_FILE -C /var/lib/tomcat10 --strip-components=1
    rm $TOMCAT_TARBALL_FILE

    cp ../install/config_files/server.xml.tomcat10 /var/lib/tomcat10/conf/server.xml
    cp /tmp/context.xml.bak /var/lib/tomcat10/conf/context.xml

    mkdir -p /var/log/tomcat10
    rm -rf /var/lib/tomcat10/logs
    ln -s /var/log/tomcat10 /var/lib/tomcat10/logs
    chown -R tomcat /var/lib/tomcat10 /var/log/tomcat10
    chgrp -R tomcat /var/lib/tomcat10 /var/log/tomcat10

    # Point the tomcat user's home at the new CATALINA_HOME. systemd derives
    # the runtime $HOME from this passwd entry, and the AWS SDK reads
    # $HOME/.aws/credentials. The old tomcat9 home (e.g. /var/lib/tomcat9) may
    # no longer exist, so realign it now.
    usermod -d /var/lib/tomcat10 tomcat

    mkdir -p /etc/systemd/system/tomcat10.service.d
    cp ../install/config_files/tomcat10.service /etc/systemd/system/tomcat10.service
    JAVA_HOME=$(readlink -f /usr/bin/java | sed "s:bin/java::")
    JH="Environment=\"JAVA_HOME=$JAVA_HOME\""
    sed -i "/JAVA_HOME/c$JH" /etc/systemd/system/tomcat10.service
    cp ../install/config_files/override.conf /etc/systemd/system/tomcat10.service.d/override.conf
    systemctl daemon-reload
    systemctl enable tomcat10

    a2enmod proxy
    a2enmod proxy_ajp

    TOMCAT_VERSION=tomcat10
    TOMCAT_USER=tomcat
    echo "=== Tomcat 10 migration complete ==="
fi

if ! platform_setup; then
    echo "Your server has not been patched."
    exit 1
fi
TOMCAT_VERSION=$TOMCAT_SERVICE
CATALINA_HOME=$TOMCAT_BASE_DIR

# Copy postgres driver
cp -r $deploy_from/jdbc/* $TOMCAT_LIB/

# version 26.06 - ensure the JDBC connection pool validates connections so a
# connection dropped by the database during an idle period is detected and
# replaced instead of being handed to the application (caused intermittent 500s
# after a page was left idle for a long time). Patched in place so the existing
# datasource url/username/password are preserved.
CONTEXT_FILE=$TOMCAT_CONF_DIR/context.xml
if [ -f "$CONTEXT_FILE" ] && ! grep -q "testWhileIdle" "$CONTEXT_FILE"; then
    echo "Adding JDBC connection pool validation to $CONTEXT_FILE"
    sudo cp "$CONTEXT_FILE" "$CONTEXT_FILE.bak.`date +%Y%m%d%H%M%S`"
    cat > /tmp/patch_context.py <<'PYEOF'
import re, sys
f = sys.argv[1]
s = open(f).read()
attrs = ('          testOnBorrow="true"\n'
         '          testWhileIdle="true"\n'
         '          validationQuery="SELECT 1"\n'
         '          validationInterval="30000"\n'
         '          timeBetweenEvictionRunsMillis="30000"\n'
         '          minEvictableIdleTimeMillis="60000"')
def fix(m):
    block = m.group(0)
    # drop any pre-existing pool-validation attributes so a consistent set is applied
    block = re.sub(r'\n\s*(testOnBorrow|testWhileIdle|validationQuery|validationInterval|'
                   r'timeBetweenEvictionRunsMillis|minEvictableIdleTimeMillis)="[^"]*"', '', block)
    # insert the validation attributes just before the closing />
    block = re.sub(r'\s*/>\s*$', '\n' + attrs + '/>', block)
    return block
# each jdbc datasource Resource element (from <Resource ... name="jdbc/... up to />)
s = re.sub(r'<Resource\b[^>]*?name="jdbc/[^>]*?/>', fix, s, flags=re.S)
open(f, 'w').write(s)
PYEOF
    sudo python3 /tmp/patch_context.py "$CONTEXT_FILE"
    rm -f /tmp/patch_context.py
    echo "JDBC pool validation added - Tomcat restart required to take effect"
fi

# Servers behind Cloudflare: refresh the Cloudflare address ranges that mod_remoteip trusts to
# supply the client address.  Only done where remoteip has been set up with CF-Connecting-IP, and
# the existing file is kept unless the new ranges are all fetched and Apache accepts them.
for REMOTEIP_CONF in /etc/apache2/conf-available/remoteip.conf /etc/httpd/conf.d/remoteip.conf /etc/apache2/conf.d/remoteip.conf; do
    if [ -f "$REMOTEIP_CONF" ] && grep -q "^RemoteIPHeader CF-Connecting-IP" "$REMOTEIP_CONF"; then
        echo "Refreshing Cloudflare address ranges in $REMOTEIP_CONF"
        CF_RANGES=$( { curl -fsS --max-time 20 https://www.cloudflare.com/ips-v4; echo; curl -fsS --max-time 20 https://www.cloudflare.com/ips-v6; } 2>/dev/null )
        CF_COUNT=$(echo "$CF_RANGES" | grep -cE '^[0-9a-fA-F:.]+/[0-9]+$')
        if [ "$CF_COUNT" -ge 10 ] && ! echo "$CF_RANGES" | grep -vE '^[0-9a-fA-F:.]+/[0-9]+$' | grep -q .; then
            cp "$REMOTEIP_CONF" "$REMOTEIP_CONF.bak"
            { echo "RemoteIPHeader CF-Connecting-IP"; echo "$CF_RANGES" | sed -n 's|^\([0-9a-fA-F:.]*/[0-9]*\)$|RemoteIPTrustedProxy \1|p'; } > "$REMOTEIP_CONF"
            if apachectl -t >/dev/null 2>&1; then
                systemctl reload $APACHE_SERVICE
                echo "$CF_COUNT Cloudflare ranges trusted"
            else
                cp "$REMOTEIP_CONF.bak" "$REMOTEIP_CONF"
                echo "Apache rejected the new Cloudflare ranges, the previous ones are kept"
            fi
        else
            echo "Could not fetch the Cloudflare ranges, the previous ones are kept"
        fi
    fi
done

# The Apache version was checked by platform_setup
a_config_dir=$APACHE_SITE_DIR

version=2608
if [ -e /smap_bin/smap_version ]; then
        version=`sudo cat /smap_bin/smap_version`
elif [ -e ~/smap_version ]; then
        version=`sudo cat ~/smap_version`
        cp ~/smap_version /smap_bin
fi

echo "Current Smap Version is $version"

# Enable pg_stat_statements on a locally managed database.  install.sh only copies
# postgresql.conf on a fresh install, so servers upgraded from an earlier release never
# pick it up from there.  ALTER SYSTEM writes postgresql.auto.conf, which is left alone if
# postgresql.conf is later replaced, so the setting survives future installs.
#
# shared_preload_libraries needs a restart, which deploy.sh already does for a local
# database, so this takes effect on the next deploy and sd.sql creates the extension then.
#
# A remote database (RDS) cannot be changed this way - ALTER SYSTEM is blocked and the
# setting belongs in a DB parameter group.  See RDS_TUNING.md.
if [ "$DBHOST" = "127.0.0.1" ]; then
    preload_now=`echo "show shared_preload_libraries" | sudo -i -u postgres $PSQL -tA -d survey_definitions 2>/dev/null`
    preload_set=`echo "$preload_now" | grep -c pg_stat_statements`
    if [ "$preload_set" -eq 0 ]; then
        # Keep anything already preloaded - the setting is a list and is replaced, not added to
        if [ -z "$preload_now" ]; then
            preload_new="pg_stat_statements"
        else
            preload_new="$preload_now,pg_stat_statements"
        fi
        echo "Enabling pg_stat_statements (takes effect when postgres restarts)"
        echo "alter system set shared_preload_libraries = '$preload_new'" | sudo -i -u postgres $PSQL -q -d survey_definitions
    fi

    # Its settings are only recognised once it is loaded, before PostgreSQL 17, so are set on
    # the deploy after the restart that loads it
    stat_max=`echo "show pg_stat_statements.max" | sudo -i -u postgres $PSQL -tA -d survey_definitions 2>/dev/null`
    if [ -n "$stat_max" ] && [ "$stat_max" != "10000" ]; then
        echo "alter system set pg_stat_statements.max = 10000" | sudo -i -u postgres $PSQL -q -d survey_definitions
        echo "alter system set pg_stat_statements.track = 'top'" | sudo -i -u postgres $PSQL -q -d survey_definitions
        echo "alter system set pg_stat_statements.track_utility = off" | sudo -i -u postgres $PSQL -q -d survey_definitions
    fi

    # Each web application gets its own pair of pools from context.xml, so the default of 100
    # connections is used up at tomcat startup.  install.sh only sets 400 where it copies its
    # postgresql.conf (Debian and Ubuntu), so other installs and older servers are raised here.
    # Takes effect when postgres restarts.  Never lowered
    max_conn=`echo "show max_connections" | sudo -i -u postgres $PSQL -tA -d survey_definitions 2>/dev/null`
    if [ -n "$max_conn" ] && [ "$max_conn" -lt 400 ]; then
        echo "Raising max_connections from $max_conn to 400 (takes effect when postgres restarts)"
        echo "alter system set max_connections = 400" | sudo -i -u postgres $PSQL -q -d survey_definitions
    fi
fi

# Apply an upgrade SQL file to a database: apply_sql <file> <database>
#
# ALTER TABLE has to wait for queries already running on the table, and while it waits every new
# query on that table queues behind it.  On a busy server one long report on upload_event held up
# an ALTER for minutes, and with it every logon and submission.  So:
#   - changes already made are skipped without locking the table (sql_skip_done.awk)
#   - a statement gives up after waiting 5 seconds for a lock, instead of blocking the server, except
#     concurrent index builds and drops, which do not block other queries while they wait
#   - if any statement gave up, the file is applied again after a pause; the files can be applied
#     any number of times
apply_sql() {
	tries=1
	while :
	do
		out=`{ echo "set lock_timeout = '5s';"; awk -v lock_timeout=5s -f ./sql_skip_done.awk $1; } | sudo -i -u postgres $PSQL -q -d $2 2>&1`
		echo "$out" | grep -v "inline_code_block"
		if ! echo "$out" | grep -q "lock timeout"; then
			break
		fi
		if [ $tries -ge 10 ]; then
			echo "Tables were still busy after $tries attempts to apply $1: run patchdb.sh again when the server is quieter"
			break
		fi
		echo "Some tables were busy, applying $1 again in 30 seconds"
		tries=`expr $tries + 1`
		sleep 30
	done
}

# Apply database patches

if [ $version -lt "1908" ]
then
echo "applying pre 1909 patches to survey_definitions"
apply_sql ./sd_pre_1908.sql survey_definitions | grep -v "already exists" | grep -v "duplicate key" | grep -vi "addgeometrycolumn" | grep -v "implicit index" | grep -v "skipping" | grep -v "is duplicated" | grep -v "create unique index" | grep -v CONTEXT
fi

if [ $version -lt "2306" ]
then
echo "applying pre 2306 patches to survey_definitions"
apply_sql ./sd_pre_2306.sql survey_definitions | grep -v "already exists" | grep -v "duplicate key" | grep -vi "addgeometrycolumn" | grep -v "implicit index" | grep -v "skipping" | grep -v "is duplicated" | grep -v "create unique index" | grep -v CONTEXT
fi

echo "applying new patches to survey_definitions"
apply_sql ./sd.sql survey_definitions | grep -v "already exists" | grep -v "duplicate key" | grep -vi "addgeometrycolumn" | grep -v "implicit index" | grep -v "skipping" | grep -v "is duplicated" | grep -v "create unique index" | grep -v CONTEXT | grep -v "does not exist"

echo "applying patches to results"
apply_sql ./results.sql results | grep -v "already exists"

# Map regions from before 26.11 have no survey bundle and can no longer be used or deleted.  Their
# tables are in the results database, so they are dropped here, where both databases can be reached.
# A table is only dropped if its name is one the old code could make and no grid uses it
echo "select r.table_name from regions r where r.group_survey_ident is null and r.table_name ~ '^r_[0-9]+_[a-z0-9_]+$' and not exists (select 1 from regions g where g.table_name = r.table_name and g.group_survey_ident is not null)" \
        | sudo -i -u postgres $PSQL -tA -d survey_definitions 2>/dev/null \
        | while read t; do
    echo "Dropping old map region table $t"
    echo "drop table if exists $t" | sudo -i -u postgres $PSQL -q -d results
done
echo "delete from regions where group_survey_ident is null" | sudo -i -u postgres $PSQL -q -d survey_definitions


# Version 14.02
if [ $version -lt "1402" ]
then
	echo "Applying patches for version 14.02"
	sudo apt-get install gdal-bin
fi

# version 14.03
if [ $version -lt "1403" ]
then
	echo "Applying patches for version 14.03"
	echo "set up forwarding - assumes uploaded files are under /smap"
        sudo cp -v  ../install/config_files/subscribers_fwd.conf /etc/init
        sudo cp -v  ../install/subscribers.sh /smap_bin
	sudo sed -i "s#{your_files}#/smap#g" /etc/init/subscribers_fwd.conf
	echo "Modifying URLs of attachments to remove hostname, also moving uploaded files to facilitate forwarding of old surveys"
	java -jar version1/patch.jar apply survey_definitions results
	sudo chown -R $TOMCAT_version /smap/uploadedSurveys
fi

# version 14.08
if [ $version -lt "1408" ]
then
echo "Applying patches for version 14.08"
echo "installing ffmpeg"
if [ $(cat /etc/*-release | grep "DISTRIB_CODENAME=" | cut -d "=" -f2) == 'trusty' ];
then  
sudo add-apt-repository 'deb  http://ppa.launchpad.net/jon-severinsson/ffmpeg/ubuntu trusty main'  && sudo add-apt-repository 'deb  http://ppa.launchpad.net/jon-severinsson/ffmpeg/ubuntu saucy main'  && sudo apt-get update
fi
sudo apt-get update -y
sudo apt-get install ffmpeg -y
fi

# version 14.10

if [ $version -lt "1410" ]
then
echo "Applying patches for version 14.10"
sudo chown -R $TOMCAT_version /var/log/subscribers
fi

# version 14.11
# Yes 14.11 patches being reapplied as last release was actually 14.10.02
if [ $version -lt "1411" ]
then
echo "Applying patches for version 14.11"
sudo chown -R $TOMCAT_version /smap/attachments
fi


# version 15.01
if [ $version -lt "1501" ]
then
echo "Applying patches for version 15.01"
sudo mkdir /smap/media/organisation
sudo chown -R $TOMCAT_version /smap/media
fi

# version 15.02
if [ $version -lt "1502" ]
then
echo "Applying patches for version 15.02"
sudo rm /var/lib/$TOMCAT_VERSION/webapps/fieldManager.war
fi

# version 15.03
if [ $version -lt "1503" ]
then
sudo mkdir /smap_bin/resources
sudo mkdir /smap_bin/resources/css
fi

# version 15.09
if [ $version -lt "1509" ]
then

# Patch the database
java -jar version1/patch1505.jar apply survey_definitions results

cd ../install
# Set up new apache configuration structure

if [ ! -f "$a_config_dir/smap.conf.bu" ]; then
    sudo cp  $a_config_dir/smap.conf $a_config_dir/smap.conf.bu
fi
platform_template config_files/a24-smap.conf $a_config_dir/smap.conf

if [ ! -f "$a_config_dir/smap-ssl.conf.bu" ]; then
    sudo cp $a_config_dir/smap-ssl.conf $a_config_dir/smap-ssl.conf.bu
fi
platform_template config_files/a24-smap-ssl.conf $a_config_dir/smap-ssl.conf

sudo a2ensite  smap.conf
sudo a2ensite  smap-ssl.conf

# Disable default sites - TODO find some way of smap coexistign with other sites on the same apache server automatically
sudo a2dissite 000-default
sudo a2dissite default-ssl

cd ../deploy

# Create miscelaneous directory
sudo mkdir /smap/misc
sudo chown $TOMCAT_version /smap/misc

fi

# version 15.11
if [ $version -lt "1511" ]
then
java -jar version1/patch.jar apply survey_definitions results
fi

# version 16.01
if [ $version -lt "1601" ]
then
	java -jar version1/patchcomplete.jar apply survey_definitions results
fi

# version 16.02
if [ $version -lt "1602" ]
then
	echo "no patches for 16.02"
fi

# version 16.03
if [ $version -lt "1603" ]
then
	echo "no patches for 16.03"
fi

# version 16.12
if [ $version -lt "1612" ]
then
echo "Applying patches for version 16.12"
sudo mkdir /smap_bin
sudo mkdir /smap_bin/resources
sudo mkdir /smap_bin/resources/css

sudo apt-get install python-dev -y
sudo apt-get install libxml2-dev -y
sudo apt-get install libxslt-dev
sudo apt-get install libxslt1-dev -y
sudo apt-get install git -y
sudo apt-get install python-setuptools -y
sudo easy_install pip
sudo pip install setuptools --no-use-wheel --upgrade
sudo pip install xlrd
sudo rm -rf src/pyxform
sudo pip install -e git+https://github.com/UW-ICTD/pyxform.git@master#egg=pyxform
sudo rm -rf /smap_bin/pyxform
sudo cp -r src/pyxform/pyxform/ /smap_bin
sudo a2enmod headers

sudo chown -R $TOMCAT_version /smap_bin

fi

# version 16.12
if [ $version -lt "1612" ]
then
	echo '# copy subscriber service files'
	service_dir="/etc/systemd/system"
	platform_template ../install/config_files/subscribers.service $service_dir/subscribers.service
	sudo chmod 664 $service_dir/subscribers.service
	platform_template ../install/config_files/subscribers_fwd.service $service_dir/subscribers_fwd.service
	sudo chmod 664 $service_dir/subscribers_fwd.service
fi

# Version 24.04
if [ $version -lt "2410" ]; then
	sudo a2enmod session
	sudo a2enmod request
	sudo a2enmod auth_form
	sudo a2enmod session_cookie
	sudo a2enmod session_crypto
fi

if [ ! -d "/smap/settings" ]
then
    mkdir /smap/settings
    cp ~ubuntu/region /smap/settings
    cp ~ubuntu/hostname /smap/settings
    cp ~ubuntu/bucket /smap/settings
    cp ~ubuntu/subscriber /smap/settings
fi

#####################################################################################
# All versions
# Copy the new apache configuration files and tomcat directory access
# Copy aws credentials

if [ -f $deploy_from/resources/properties/credentials ]
then
    # Resolve the tomcat user's home directory. systemd sets $HOME for the
    # tomcat service from this passwd entry, and the AWS SDK reads
    # $HOME/.aws/credentials. On servers migrated from tomcat9 the passwd home
    # can be stale (e.g. /var/lib/tomcat9, which no longer exists), so realign
    # it with the live CATALINA_HOME before copying. This self-heals servers
    # that were migrated before this fix and never re-run the migration block.
    TOMCAT_HOME=$(getent passwd $TOMCAT_USER | cut -d: -f6)
    NEEDS_HOME_FIX=false
    if [ -z "$TOMCAT_HOME" ] || [ ! -d "$TOMCAT_HOME" ] || [ "$TOMCAT_HOME" != "$CATALINA_HOME" ]; then
        NEEDS_HOME_FIX=true
    fi
    if [ "$NEEDS_HOME_FIX" = "true" ]; then
        echo "Tomcat user home '$TOMCAT_HOME' missing or stale; setting to $CATALINA_HOME"
        # usermod cannot change the home of a user that owns running processes.
        # patchdb.sh otherwise leaves them up, so stop every service that runs
        # as $TOMCAT_USER (tomcat plus the subscriber processes) for the change.
        # Note which were running, so only those are started again.  On a new install the
        # subscribers are not set up yet, deploy.sh starts them
        was_running=""
        for svc in $TOMCAT_VERSION subscribers subscribers_fwd
        do
            systemctl is-active --quiet $svc && was_running="$was_running $svc"
        done
        sudo systemctl stop $TOMCAT_VERSION subscribers subscribers_fwd
        sudo usermod -d $CATALINA_HOME $TOMCAT_USER
        TOMCAT_HOME=$CATALINA_HOME
    fi
    # Clear a stale .aws that is a plain file or broken symlink, not a dir;
    # otherwise mkdir -p errors "File exists" and the cp fails "Not a directory".
    [ -d "$TOMCAT_HOME/.aws" ] || sudo rm -f "$TOMCAT_HOME/.aws"
    sudo mkdir -p $TOMCAT_HOME/.aws
    sudo cp $deploy_from/resources/properties/credentials $TOMCAT_HOME/.aws/credentials
    sudo chown -R $TOMCAT_USER $TOMCAT_HOME/.aws
    # Restart with the corrected home and credentials already in place
    if [ "$NEEDS_HOME_FIX" = "true" ] && [ -n "$was_running" ]; then
        sudo systemctl start $was_running
    fi
    # update any other existing credential files
    for f in `locate .aws/credentials 2>/dev/null`
    do
        echo "processing $f"
        cp $deploy_from/resources/properties/credentials $f
    done
fi
sudo cp  $deploy_from/resources/properties/setcredentials.sh /smap_bin
if [ -f $TOMCAT_BASE_DIR/bin/setenv.sh ]; then
	envset=`cat $TOMCAT_BASE_DIR/bin/setenv.sh | grep -c "setcredentials"`
	if [ $envset -eq 0 ]; then
		echo ". /smap_bin/setcredentials.sh" | sudo tee -a $TOMCAT_BASE_DIR/bin/setenv.sh 
	fi
fi


cd ../install
chmod +x apacheConfig.sh
./apacheConfig.sh

mkdir -p /etc/systemd/system/$TOMCAT_SERVICE.service.d
cp config_files/override.conf /etc/systemd/system/$TOMCAT_SERVICE.service.d/override.conf

# Make sure there is a logging properties file in the settings directory
if [ ! -f "/smap/settings/smap-logging.properties" ]; then
    echo "Default logging properties file added"
    sudo cp config_files/smap-logging.properties /smap/settings
fi

# Make sure exiftool is installed (used by processAttachment.sh to preserve exif data)
if ! command -v exiftool >/dev/null 2>&1; then
    echo "installing exiftool"
    pkg_install $PKG_EXIFTOOL
fi

systemctl daemon-reload
cd ../deploy
 

# Get the AWS language codes
cp language_codes.csv /smap_bin
echo "truncate language_codes" | sudo -i -u postgres $PSQL -d survey_definitions
echo "\COPY language_codes (code, aws_translate, aws_transcribe, transcribe_default, transcribe_medical) FROM '/smap_bin/language_codes.csv' DELIMITER ',' CSV HEADER;" | sudo -i -u postgres $PSQL -d survey_definitions

# Set the full version in the database for the about page
echo "Setting version for about page"
full_version=`cat ./full_version`
echo "update server set version = '$full_version'" | sudo -i -u postgres $PSQL -q -d survey_definitions 2>&1

# update version reference
echo "2608" > /smap_bin/smap_version
