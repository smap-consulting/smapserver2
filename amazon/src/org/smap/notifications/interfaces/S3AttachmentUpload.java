package org.smap.notifications.interfaces;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.logging.Logger;

import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/*
 * Static class to upload attachments to S3 
 * Fast (hopefully)
 */
public class S3AttachmentUpload {

	private S3AttachmentUpload() {
		
	}
	
	private static S3Client s3;
	private static String bucket;
	private static String region;
	private static boolean s3Enabled = true;
	
	static Logger log = Logger.getLogger(AWSService.class.getName());
	
	public static void put(String basePath, String filePath) throws Exception {
		
		if(s3Enabled) {
			
			initialise(basePath);		// Initialise first time through
			
			if(s3Enabled) {				// Check again as the initialisation may have set s3Enabled to false
				/*
				 * Send the file
				 */
				File file = new File(filePath);
				String s3Path = filePath.substring(basePath.length() + 1);
				if(file.exists()) {
					s3.putObject(PutObjectRequest.builder().bucket(bucket).key(s3Path).build(),
							Paths.get(filePath));
				} else {
					log.info("Error uploading to S3: File not found: " + file.getAbsolutePath());
				}
			}
		}
		
	}
	
	public static void get(String basePath, String filePath) throws IOException {
		
		if(s3Enabled) {
			
			initialise(basePath);		// Initialise first time through
			
			/*
			 * Get the file
			 */
			String s3Path = filePath.substring(basePath.length() + 1);
			log.info("Getting archived XML file " + filePath + " from bucket " + bucket + " in region " + region);
			ResponseInputStream<GetObjectResponse> s3is = s3.getObject(GetObjectRequest.builder()
					.bucket(bucket).key(s3Path).build());
	        FileOutputStream fos = new FileOutputStream(new File(filePath));
	        byte[] read_buf = new byte[1024];
	        int read_len = 0;
	        while ((read_len = s3is.read(read_buf)) > 0) {
	        	fos.write(read_buf, 0, read_len);
	        }
	        s3is.close();
	        fos.close();
			
		}
		
	}
	
	/*
	 * Get a file from S3 as a byte array
	 * Returns null if S3 is not enabled or the file is not on S3
	 * The file is not written to disk, this is used by reports which only need to read the media
	 */
	public static byte[] getBytes(String basePath, String filePath, long maxBytes) throws IOException {

		byte [] bytes = null;

		if(s3Enabled) {

			initialise(basePath);		// Initialise first time through

			if(s3Enabled) {				// Check again as the initialisation may have set s3Enabled to false
				String s3Path = getS3Path(basePath, filePath);
				if(s3Path != null) {
					try (ResponseInputStream<GetObjectResponse> s3is = s3.getObject(GetObjectRequest.builder()
							.bucket(bucket).key(s3Path).build())) {

						Long len = s3is.response().contentLength();
						if(len != null && len > maxBytes) {
							log.info("Error: S3 object " + s3Path + " of size " + len
									+ " exceeds the maximum size that can be read into memory: " + maxBytes);
						} else {
							bytes = s3is.readAllBytes();
						}
					} catch (NoSuchKeyException e) {
						bytes = null;
					}
				}
			}
		}

		return bytes;
	}

	/*
	 * Get a file from S3 and write it to the specified destination
	 * Returns false if S3 is not enabled or the file is not on S3
	 */
	public static boolean getToFile(String basePath, String filePath, File dest) throws IOException {

		boolean found = false;

		if(s3Enabled) {

			initialise(basePath);		// Initialise first time through

			if(s3Enabled) {				// Check again as the initialisation may have set s3Enabled to false
				String s3Path = getS3Path(basePath, filePath);
				if(s3Path != null) {
					try (ResponseInputStream<GetObjectResponse> s3is = s3.getObject(GetObjectRequest.builder()
							.bucket(bucket).key(s3Path).build())) {

						Files.copy(s3is, dest.toPath(), StandardCopyOption.REPLACE_EXISTING);
						found = true;
					} catch (NoSuchKeyException e) {
						found = false;
					}
				}
			}
		}

		return found;
	}

	/*
	 * Convert a local file path into the key used to store that file on S3
	 */
	private static String getS3Path(String basePath, String filePath) {
		String s3Path = null;
		if(filePath != null && basePath != null && filePath.startsWith(basePath + "/")) {
			s3Path = filePath.substring(basePath.length() + 1);
		} else {
			log.info("Error: file path " + filePath + " is not under the base path " + basePath);
		}
		return s3Path;
	}

	/*
	 * Remove a file's copy from S3, if S3 is used.  Removing a key that is not there is not an error.
	 * If the bucket keeps versions, earlier versions stay until the bucket's own rules remove them.
	 */
	public static void delete(String basePath, String filePath) throws Exception {

		if(s3Enabled) {

			initialise(basePath);		// Initialise first time through

			if(s3Enabled) {				// Check again as the initialisation may have set s3Enabled to false
				String s3Path = getS3Path(basePath, filePath);
				if(s3Path != null) {
					s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(s3Path).build());
				}
			}
		}
	}

	/*
	 * An object in the bucket, as listed
	 */
	public static class StoredObject {
		public String key;
		public Instant lastModified;
	}

	/*
	 * True if files are kept in S3 on this server
	 */
	public static boolean isEnabled(String basePath) {
		if(s3Enabled) {
			initialise(basePath);
		}
		return s3Enabled;
	}

	/*
	 * List the objects under a folder, such as "attachments/", passing them on a page of up to 1000 at a time
	 */
	public static void list(String basePath, String prefix, Consumer<List<StoredObject>> page) {

		if(!isEnabled(basePath) || !isFolder(prefix)) {
			return;
		}
		ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(bucket).prefix(prefix).build();
		for(ListObjectsV2Response response : s3.listObjectsV2Paginator(request)) {
			List<StoredObject> objects = new ArrayList<>();
			for(S3Object o : response.contents()) {
				StoredObject so = new StoredObject();
				so.key = o.key();
				so.lastModified = o.lastModified();
				objects.add(so);
			}
			if(!objects.isEmpty()) {
				page.accept(objects);
			}
		}
	}

	/*
	 * Remove objects by key, up to 1000 in each request.  Returns the number removed.
	 * If the bucket keeps versions, earlier versions stay until the bucket's own rules remove them.
	 */
	public static int deleteKeys(String basePath, List<String> keys) {

		int removed = 0;
		if(!isEnabled(basePath) || keys == null) {
			return 0;
		}
		for(int i = 0; i < keys.size(); i += 1000) {
			List<ObjectIdentifier> ids = new ArrayList<>();
			for(String k : keys.subList(i, Math.min(i + 1000, keys.size()))) {
				ids.add(ObjectIdentifier.builder().key(k).build());
			}
			DeleteObjectsResponse response = s3.deleteObjects(DeleteObjectsRequest.builder()
					.bucket(bucket)
					.delete(Delete.builder().objects(ids).quiet(true).build())
					.build());
			int failed = 0;
			for(S3Error e : response.errors()) {
				failed++;
				log.info("Error removing from S3: " + e.key() + " : " + e.message());
			}
			removed += ids.size() - failed;
		}
		return removed;
	}

	/*
	 * Remove every object in a folder, such as "attachments/s1_23/".  Returns the number removed.
	 */
	public static int deleteFolder(String basePath, String prefix) {

		// Never a top level folder such as "attachments/"
		if(!isFolder(prefix) || prefix.indexOf('/') == prefix.length() - 1) {
			return 0;
		}
		int [] removed = {0};
		list(basePath, prefix, page -> {
			List<String> keys = new ArrayList<>();
			for(StoredObject o : page) {
				keys.add(o.key);
			}
			removed[0] += deleteKeys(basePath, keys);
		});
		return removed[0];
	}

	/*
	 * A folder, never the whole bucket
	 */
	private static boolean isFolder(String prefix) {
		return prefix != null && prefix.endsWith("/") && prefix.length() > 2 && !prefix.startsWith("/");
	}

	/*
	 * Check to see if a file exists
	 */
	public static boolean exists(String basePath, String filePath) {
		boolean exists = false;
		
		if(s3Enabled) {
			
			initialise(basePath);		// Initialise first time through
			
			String s3Path = filePath.substring(basePath.length() + 1);
			log.info("Checking for file on S3 " + filePath + " from bucket " + bucket + " in region " + region);
			try {
				s3.headObject(HeadObjectRequest.builder().bucket(bucket).key(s3Path).build());
				exists = true;
			} catch (NoSuchKeyException e) {
				exists = false;
			}
		}
		return exists;
	}
	
	private static void initialise(String basePath) {
		if(s3 == null) {
			
			bucket = getSettingFromFile(basePath + "/settings/bucket");
			if(bucket == null) {
				s3Enabled = false;
				log.info("S3 not enabled");
			} else {
				region = getSettingFromFile(basePath + "/settings/region");

				s3 = S3Client.builder()
						.region(Region.of(region))
						.credentialsProvider(DefaultCredentialsProvider.create())
						.build();
			}
		}
	}
	
	private static String getSettingFromFile(String filePath) {
		
		String setting = null;
		try {
			List<String> lines = Files.readAllLines(new File(filePath).toPath());
			if(lines.size() > 0) {
				setting = lines.get(0);
			}
		} catch (Exception e) {

		}

		return setting;
	}
	
}
