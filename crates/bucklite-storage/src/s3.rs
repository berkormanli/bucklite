use crate::{ConditionalGet, GetOutput, ObjectMeta, ObjectStore};
use async_trait::async_trait;
use bucklite_core::{BuckliteError, Result};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, ObjectMeta as OsMeta, ObjectStore as OsTrait, ObjectStoreExt, PutMode, PutOptions,
    UpdateVersion,
};
use std::ops::Range;

/// Explicit AWS / R2 credentials for `S3Store`.
#[derive(Debug, Clone)]
pub struct S3Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

/// Configuration for connecting to AWS S3, Cloudflare R2, MinIO, or any S3-compatible store.
#[derive(Debug, Clone)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub credentials: Option<S3Credentials>,
    pub virtual_hosted_style: bool,
}

impl S3Config {
    /// Parses an `s3://bucket/optional/prefix` URI.
    pub fn from_uri(uri: &str) -> Result<Self> {
        let rest = uri.strip_prefix("s3://").ok_or_else(|| {
            BuckliteError::invalid_input(format!(
                "invalid S3 URI {uri:?}: expected s3://<bucket>[/<prefix>]"
            ))
        })?;
        let (bucket, prefix) = match rest.split_once('/') {
            Some((b, p)) => (b, p),
            None => (rest, ""),
        };
        if bucket.is_empty() {
            return Err(BuckliteError::invalid_input(format!(
                "missing bucket name in S3 URI {uri:?}"
            )));
        }
        Ok(Self {
            bucket: bucket.to_string(),
            prefix: prefix.trim_matches('/').to_string(),
            endpoint: None,
            region: Some("auto".to_string()),
            credentials: None,
            virtual_hosted_style: false,
        })
    }
}

/// S3 / Cloudflare R2 / MinIO backend powered by `object_store::aws::AmazonS3`.
#[derive(Debug)]
pub struct S3Store {
    inner: AmazonS3,
}

impl S3Store {
    pub fn new(config: &S3Config) -> Result<Self> {
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&config.bucket)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_virtual_hosted_style_request(config.virtual_hosted_style);

        if let Some(region) = &config.region {
            builder = builder.with_region(region);
        }
        if let Some(endpoint) = &config.endpoint {
            if endpoint.starts_with("http://") {
                builder = builder.with_allow_http(true);
            }
            builder = builder.with_endpoint(endpoint);
        }
        if let Some(creds) = &config.credentials {
            builder = builder
                .with_access_key_id(&creds.access_key_id)
                .with_secret_access_key(&creds.secret_access_key);
            if let Some(token) = &creds.session_token {
                builder = builder.with_token(token);
            }
        }

        let inner = builder
            .build()
            .map_err(|e| BuckliteError::storage(format!("failed to build S3 client: {e}")))?;
        Ok(Self { inner })
    }

    fn convert_meta(meta: OsMeta) -> ObjectMeta {
        ObjectMeta {
            key: meta.location.to_string(),
            size: meta.size,
            etag: meta.e_tag.unwrap_or_default(),
            last_modified_ms: meta.last_modified.timestamp_millis().max(0) as u64,
        }
    }

    fn map_err(err: object_store::Error) -> BuckliteError {
        match err {
            object_store::Error::NotFound { path, source } => {
                BuckliteError::not_found(format!("{path}: {source}"))
            }
            object_store::Error::AlreadyExists { path, source } => {
                BuckliteError::already_exists(format!("{path}: {source}"))
            }
            object_store::Error::Precondition { path, source } => {
                BuckliteError::fenced(format!("{path}: {source}"))
            }
            other => BuckliteError::storage(other.to_string()),
        }
    }
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn get(&self, key: &str) -> Result<GetOutput> {
        let path = ObjPath::from(key);
        let res = self.inner.get(&path).await.map_err(Self::map_err)?;
        let meta = Self::convert_meta(res.meta.clone());
        let data = res.bytes().await.map_err(Self::map_err)?;
        Ok(GetOutput { data, meta })
    }

    async fn get_if_none_match(&self, key: &str, etag: &str) -> Result<ConditionalGet> {
        let path = ObjPath::from(key);
        let opts = GetOptions::new().with_if_none_match(Some(etag));
        match self.inner.get_opts(&path, opts).await {
            Ok(res) => {
                let meta = Self::convert_meta(res.meta.clone());
                let data = res.bytes().await.map_err(Self::map_err)?;
                Ok(ConditionalGet::Modified(GetOutput { data, meta }))
            }
            Err(object_store::Error::NotModified { .. }) => Ok(ConditionalGet::NotModified),
            Err(e) => Err(Self::map_err(e)),
        }
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let path = ObjPath::from(key);
        self.inner
            .get_range(&path, range)
            .await
            .map_err(Self::map_err)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let path = ObjPath::from(key);
        let meta = self.inner.head(&path).await.map_err(Self::map_err)?;
        Ok(Self::convert_meta(meta))
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let path = ObjPath::from(key);
        let size = data.len() as u64;
        let res = self
            .inner
            .put(&path, data.into())
            .await
            .map_err(Self::map_err)?;
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            etag: res.e_tag.unwrap_or_default(),
            last_modified_ms: crate::now_unix_ms(),
        })
    }

    async fn put_if_not_exists(&self, key: &str, data: Bytes) -> Result<ObjectMeta> {
        let path = ObjPath::from(key);
        let size = data.len() as u64;
        let opts = PutOptions::from(PutMode::Create);
        let res = self
            .inner
            .put_opts(&path, data.into(), opts)
            .await
            .map_err(Self::map_err)?;
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            etag: res.e_tag.unwrap_or_default(),
            last_modified_ms: crate::now_unix_ms(),
        })
    }

    async fn put_if_match(&self, key: &str, data: Bytes, etag: &str) -> Result<ObjectMeta> {
        let path = ObjPath::from(key);
        let size = data.len() as u64;
        let opts = PutOptions::from(PutMode::Update(UpdateVersion {
            e_tag: Some(etag.to_string()),
            version: None,
        }));
        let res = self
            .inner
            .put_opts(&path, data.into(), opts)
            .await
            .map_err(Self::map_err)?;
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            etag: res.e_tag.unwrap_or_default(),
            last_modified_ms: crate::now_unix_ms(),
        })
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let path = ObjPath::from(key);
        self.inner.delete(&path).await.map_err(Self::map_err)
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let prefix_path = if prefix.is_empty() {
            None
        } else {
            Some(ObjPath::from(prefix.trim_end_matches('/')))
        };
        let items: Vec<OsMeta> = self
            .inner
            .list(prefix_path.as_ref())
            .try_collect()
            .await
            .map_err(Self::map_err)?;
        Ok(items
            .into_iter()
            .filter(|m| m.location.as_ref().starts_with(prefix))
            .map(Self::convert_meta)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_s3_uris() {
        let cfg = S3Config::from_uri("s3://my-bucket/tenants/acme/").unwrap();
        assert_eq!(cfg.bucket, "my-bucket");
        assert_eq!(cfg.prefix, "tenants/acme");
        assert_eq!(cfg.region.as_deref(), Some("auto"));

        let root_cfg = S3Config::from_uri("s3://my-bucket").unwrap();
        assert_eq!(root_cfg.bucket, "my-bucket");
        assert_eq!(root_cfg.prefix, "");

        assert!(S3Config::from_uri("https://example.com/bucket").is_err());
        assert!(S3Config::from_uri("s3:///no-bucket").is_err());
    }
}
