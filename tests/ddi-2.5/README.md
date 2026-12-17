# DDI Codebook 2.5 schema

A copy of the DDI Codebook 2.5 XML schema, used by `sdDAL/test/codebook/run.sh` to check that the DDI export is valid.

It is kept here, outside the Eclipse projects, because the XHTML files are modules of `ddi-xhtml11.xsd` and do not
validate on their own.  The DOCTYPE in `XHTML/xhtml-charent-1.xsd` that loads the XHTML character entity files has been
left out, as those files are not included and no schema uses the entities.
