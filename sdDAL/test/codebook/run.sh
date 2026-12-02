#!/bin/sh
#
# Run the codebook tests.  From the sdDAL directory:  test/codebook/run.sh
#
# They build a codebook from a survey made in memory and check the model, the pdf and the
# xlsx data dictionary.  Nothing is written outside target.
#
# Java 11 runs the source file as it is, so there is nothing to compile, but sdDAL itself
# has to have been built.
#
set -e

cd `dirname $0`/../..					# sdDAL

if [ ! -d target/classes ]
then
	echo "Build sdDAL first: mvn compile"
	exit 1
fi

JAVA=${JAVA_HOME:+$JAVA_HOME/bin/}java
CP=target/codebook-test-classpath.txt

mvn -q dependency:build-classpath -Dmdep.outputFile=$CP

#
# The awt font warning and the reflective access warnings from iText 5 on Java 11 are
# noise, keep them out of the report but keep the exit status of the tests
#
out=`mktemp`
if $JAVA -cp "target/classes:`cat $CP`" test/codebook/CodebookTests.java "$@" > $out 2>&1
then
	rc=0
else
	rc=$?
fi
grep -v "^WARNING\|^Warning: the fonts" $out || true
rm -f $out
exit $rc
