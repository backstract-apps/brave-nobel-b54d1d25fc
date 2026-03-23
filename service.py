from sqlalchemy.orm import Session, aliased
from database import SessionLocal
from sqlalchemy import and_, or_
from typing import *
from fastapi import Request, UploadFile, HTTPException, status
from fastapi.responses import RedirectResponse
import models, schemas
import boto3
import jwt
from datetime import datetime
import requests
import math
import random
import asyncio
from pathlib import Path
from resources import ResourceManager

import aio_pika
import httpx
import redis
from botocore.exceptions import ClientError


def convert_to_datetime(date_string):
    if date_string is None:
        return datetime.now()
    if not date_string.strip():
        return datetime.now()
    if "T" in date_string:
        try:
            return datetime.fromisoformat(date_string.replace("Z", "+00:00"))
        except ValueError:
            date_part = date_string.split("T")[0]
            try:
                return datetime.strptime(date_part, "%Y-%m-%d")
            except ValueError:
                return datetime.now()
    else:
        # Try to determine format based on first segment
        parts = date_string.split("-")
        if len(parts[0]) == 4:
            # Likely YYYY-MM-DD format
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        # Try DD-MM-YYYY format
        try:
            return datetime.strptime(date_string, "%d-%m-%Y")
        except ValueError:
            return datetime.now()

        # Fallback: try YYYY-MM-DD if not already tried
        if len(parts[0]) != 4:
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        return datetime.now()


async def post_job_create(
    request: Request,
    db: Session,
    resources: ResourceManager,
    iddd: str,
    role: str,
    username: str,
    datetime: str,
    password: str,
    url: str,
):

    # Job Create - push payload to queue (credentials from resource or env)
    import os
    import json
    import logging

    logger = logging.getLogger(__name__)
    try:

        logger.info(
            f"[JOB_QUEUE_RUNTIME] Fetching queue credentials for resource_id='resource_queue_9fc253fb597c4c4e989814e1eb77b5d8'"
        )
        mq_resource_info = resources.get_resource_by_alias(
            "resource_queue_9fc253fb597c4c4e989814e1eb77b5d8"
        )
        mq_credentials = mq_resource_info["credentials"]
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Resource info: is_platform_provisioned={mq_resource_info.get('is_platform_provisioned')}"
        )
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Credentials keys present: {list(mq_credentials.keys()) if mq_credentials else 'NO_CREDENTIALS'}"
        )
        mq_host = mq_credentials.get("host", "localhost")
        mq_port = int(mq_credentials.get("port", 5672))
        mq_username = mq_credentials.get(
            "username", mq_credentials.get("user", "guest")
        )
        mq_password = mq_credentials.get("password", "guest")
        mq_vhost = mq_credentials.get("vhost", "/")
        mq_ssl = mq_credentials.get("ssl", False)
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Using credentials: host={mq_host}, port={mq_port}, username={mq_username}, vhost={mq_vhost}, ssl={mq_ssl}"
        )

        # Use amqps:// protocol for SSL connections
        mq_protocol = "amqps" if mq_ssl else "amqp"
        # Strip leading slash from vhost (CloudAMQP vhosts like '/pcrbjpql' should become 'pcrbjpql')
        import urllib.parse

        mq_vhost_clean = mq_vhost.lstrip("/") if mq_vhost else ""
        mq_vhost_encoded = urllib.parse.quote(mq_vhost_clean, safe="")
        mq_url = f"{mq_protocol}://{mq_username}:{mq_password}@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        mq_url_masked = (
            f"{mq_protocol}://{mq_username}:***@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        )
        logger.info(f"[JOB_QUEUE_RUNTIME] Connecting to: {mq_url_masked}")
        import aio_pika
        import ssl as ssl_module

        # Create SSL context for amqps:// connections
        if mq_ssl:
            ssl_context = ssl_module.create_default_context()
            # For production, you should verify certificates. For CloudAMQP and similar services, default context works.
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Using SSL/TLS connection with certificate verification"
            )
            mq_connection = await aio_pika.connect_robust(
                mq_url, ssl_context=ssl_context
            )
        else:
            mq_connection = await aio_pika.connect_robust(mq_url)
        async with mq_connection:
            mq_channel = await mq_connection.channel()
            mq_queue = await mq_channel.declare_queue(
                "queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8", durable=True
            )
            # Payload: built from payloadFields with correct types, or single form param (legacy)

            payload_value = {
                "id": int(id),
                "username": username,
                "role": role,
                "password": password,
                "datetime": datetime,
                "url": url,
            }

            await mq_channel.default_exchange.publish(
                aio_pika.Message(
                    json.dumps(payload_value).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8",
            )
        reutrrrrrr = {
            "success": True,
            "job_name": "idkk",
            "queue": "queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8",
        }
    except Exception as e:
        reutrrrrrr = {
            "success": False,
            "error": str(e),
            "job_name": "idkk",
            "queue": "queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8",
        }

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"rrrr": reutrrrrrr},
    }
    return res


async def post_picture(
    request: Request, db: Session, resources: ResourceManager, image: UploadFile
):

    # S3 Upload Operation - Platform Provisioned
    resource_id, resource_type = resources.get_resource_info(
        "resource_storage_a9e4ad838dc04eb18998de8e399d525b"
    )
    api_base_path = resources.get_api_base_path(resource_type)

    # Stream file without loading into memory
    await image.seek(0)  # Reset file pointer
    async with httpx.AsyncClient() as client:
        upload_params = {}
        upload_params["object_key"] = image.filename

        upload_response = await client.post(
            f"{resources.platform_base_url}{api_base_path}/{resource_id}/files",
            headers=await resources.get_platform_auth_headers(),
            files={
                "file": (
                    upload_params.get("object_key", image.filename),
                    image.file,
                    image.content_type,
                )
            },
            params=upload_params,
        )
        response_data = upload_response.json()
    uploaded_image = response_data.get("value", response_data)

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"image_data": uploaded_image},
    }
    return res


async def post_cachesettest(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostCachesettest,
):
    name: str = raw_data.name
    value: str = raw_data.value

    # Cache Set Operation - User Provisioned (Direct Redis)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_cache_6379d22bcb0b49d3897efa873085fc5e"
        )
        credentials = resource_info["credentials"]

        # Initialize Redis client with user-provided credentials
        redis_client = redis.Redis(
            host=credentials.get("host", "localhost"),
            port=int(credentials.get("port", 6379)),
            db=int(credentials.get("database", 0)),
            decode_responses=True,
            password=credentials.get("auth_token") or credentials.get("password"),
            ssl=credentials.get("ssl_enabled", True),
        )

        result = redis_client.set(str(name), str(value))

        returnforcache = {
            "success": bool(result),
            "key": name,
            "value": value,
            "ttl": None,
            "size": len(str(value).encode("utf-8")),
            "metadata": {},
        }
    except Exception as e:
        returnforcache = {"success": False, "error": str(e), "key": name}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"cache_return_value": returnforcache},
    }
    return res


async def delete_deletes333(
    request: Request, db: Session, resources: ResourceManager, key: str
):

    # S3 Delete Operation - Platform Provisioned
    resource_id, resource_type = resources.get_resource_info(
        "resource_storage_45304725c24140d18fde8babe1ca0094"
    )
    api_base_path = resources.get_api_base_path(resource_type)

    try:
        async with httpx.AsyncClient() as client:
            delete_response = await client.delete(
                f"{resources.platform_base_url}{api_base_path}/{resource_id}/files/{key}",
                headers=await resources.get_platform_auth_headers(),
            )

        if delete_response.status_code == 200:
            response_data = delete_response.json()
            # Extract the actual file delete data from the platform response
            file_data = response_data.get("value", {})
            returnvar = {
                "success": True,
                "message": response_data.get("message", "File deleted successfully"),
                "file_key": file_data.get("file_key", key),
                "deleted": file_data.get("deleted", True),
                "error": None,
            }
        else:
            returnvar = {
                "success": False,
                "message": "Failed to delete file",
                "deleted": False,
                "error": delete_response.text,
            }
    except Exception as e:
        returnvar = {
            "success": False,
            "message": "Failed to delete file",
            "deleted": False,
            "error": f"Exception during delete operation: {str(e)}",
        }

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"rrrrr": returnvar},
    }
    return res


async def post_get_s3333(
    request: Request, db: Session, resources: ResourceManager, keyy: str
):

    # S3 Download Operation - Platform Provisioned
    resource_id, resource_type = resources.get_resource_info(
        "resource_storage_d94afa389d4b4985a15f94c9aa3bcc41"
    )
    api_base_path = resources.get_api_base_path(resource_type)

    try:
        async with httpx.AsyncClient() as client:

            # Generate presigned URL with expiration
            download_response = await client.get(
                f"{resources.platform_base_url}{api_base_path}/{resource_id}/files/{keyy}?expiration_minutes=1",
                headers=await resources.get_platform_auth_headers(),
            )

        if download_response.status_code == 200:
            response_data = download_response.json()
            file_data = response_data.get("value", {})
            hell = {
                "success": True,
                "file_url": file_data.get("file_url"),
                "file_key": file_data.get("file_key"),
                "content_type": file_data.get("content_type"),
                "size": file_data.get("size"),
                "last_modified": file_data.get("last_modified"),
                "etag": file_data.get("etag"),
                "expires_in": file_data.get("expires_in", 1 * 60),
                "error": None,
            }
        else:
            hell = {"success": False, "file_url": None, "error": download_response.text}
    except Exception as e:
        hell = {
            "success": False,
            "file_url": None,
            "error": f"Failed to download file: {str(e)}",
        }

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"la": hell},
    }
    return res


async def get_comments(request: Request, db: Session, resources: ResourceManager):

    query = db.query(models.Comments)

    comments_all = query.all()
    comments_all = (
        [new_data.to_dict() for new_data in comments_all]
        if comments_all
        else comments_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"comments_all": comments_all},
    }
    return res


async def post_posts(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostPosts,
):
    author_id: Union[int, float] = raw_data.author_id
    title: str = raw_data.title
    slug: str = raw_data.slug
    content: str = raw_data.content
    is_published: Union[int, float] = raw_data.is_published
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    record_to_be_added = {
        "slug": slug,
        "title": title,
        "content": content,
        "author_id": author_id,
        "is_published": is_published,
        "created_at_dt": created_at_dt,
    }
    new_posts = models.Posts(**record_to_be_added)
    db.add(new_posts)
    db.commit()
    db.refresh(new_posts)
    posts_inserted_record = new_posts.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"posts_inserted_record": posts_inserted_record},
    }
    return res


async def get_posts_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Posts)
    query = query.filter(and_(models.Posts.id == id))

    posts_one = query.first()

    posts_one = (
        (posts_one.to_dict() if hasattr(posts_one, "to_dict") else vars(posts_one))
        if posts_one
        else posts_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"posts_one": posts_one},
    }
    return res


async def post_post_tags(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostPostTags,
):
    post_id: Union[int, float] = raw_data.post_id
    tag_id: Union[int, float] = raw_data.tag_id

    record_to_be_added = {"tag_id": tag_id, "post_id": post_id}
    new_post_tags = models.PostTags(**record_to_be_added)
    db.add(new_post_tags)
    db.commit()
    db.refresh(new_post_tags)
    post_tags_inserted_record = new_post_tags.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"post_tags_inserted_record": post_tags_inserted_record},
    }
    return res


async def get_post_tags(request: Request, db: Session, resources: ResourceManager):

    query = db.query(models.PostTags)

    post_tags_all = query.all()
    post_tags_all = (
        [new_data.to_dict() for new_data in post_tags_all]
        if post_tags_all
        else post_tags_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"post_tags_all": post_tags_all},
    }
    return res


async def get_post_tags_post_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    post_id: Union[int, float],
):

    query = db.query(models.PostTags)
    query = query.filter(and_(models.PostTags.post_id == post_id))

    post_tags_one = query.first()

    post_tags_one = (
        (
            post_tags_one.to_dict()
            if hasattr(post_tags_one, "to_dict")
            else vars(post_tags_one)
        )
        if post_tags_one
        else post_tags_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"post_tags_one": post_tags_one},
    }
    return res


async def get_comments_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Comments)
    query = query.filter(and_(models.Comments.id == id))

    comments_one = query.first()

    comments_one = (
        (
            comments_one.to_dict()
            if hasattr(comments_one, "to_dict")
            else vars(comments_one)
        )
        if comments_one
        else comments_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"comments_one": comments_one},
    }
    return res


async def post_tags(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostTags,
):
    name: str = raw_data.name
    type: str = raw_data.type
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    record_to_be_added = {"name": name, "type": type, "created_at_dt": created_at_dt}
    new_tags = models.Tags(**record_to_be_added)
    db.add(new_tags)
    db.commit()
    db.refresh(new_tags)
    tags_inserted_record = new_tags.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"tags_inserted_record": tags_inserted_record},
    }
    return res


async def post_comments(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostComments,
):
    post_id: Union[int, float] = raw_data.post_id
    author_name: str = raw_data.author_name
    content: str = raw_data.content
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    record_to_be_added = {
        "content": content,
        "post_id": post_id,
        "author_name": author_name,
        "created_at_dt": created_at_dt,
    }
    new_comments = models.Comments(**record_to_be_added)
    db.add(new_comments)
    db.commit()
    db.refresh(new_comments)
    comments_inserted_record = new_comments.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"comments_inserted_record": comments_inserted_record},
    }
    return res


async def put_comments_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PutCommentsId,
):
    id: Union[int, float] = raw_data.id
    post_id: Union[int, float] = raw_data.post_id
    author_name: str = raw_data.author_name
    content: str = raw_data.content
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    query = db.query(models.Comments)
    query = query.filter(and_(models.Comments.id == id))
    comments_edited_record = query.first()

    if comments_edited_record:
        for key, value in {
            "id": id,
            "content": content,
            "post_id": post_id,
            "author_name": author_name,
            "created_at_dt": created_at_dt,
        }.items():
            setattr(comments_edited_record, key, value)

        db.commit()

        db.refresh(comments_edited_record)

        comments_edited_record = (
            comments_edited_record.to_dict()
            if hasattr(comments_edited_record, "to_dict")
            else vars(comments_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"comments_edited_record": comments_edited_record},
    }
    return res


async def delete_comments_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Comments)
    query = query.filter(and_(models.Comments.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        comments_deleted = record_to_delete.to_dict()
    else:
        comments_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"comments_deleted": comments_deleted},
    }
    return res


async def get_tags(request: Request, db: Session, resources: ResourceManager):

    query = db.query(models.Tags)

    tags_all = query.all()
    tags_all = [new_data.to_dict() for new_data in tags_all] if tags_all else tags_all

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"tags_all": tags_all},
    }
    return res


async def delete_tags_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Tags)
    query = query.filter(and_(models.Tags.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        tags_deleted = record_to_delete.to_dict()
    else:
        tags_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"tags_deleted": tags_deleted},
    }
    return res


async def get_posts(request: Request, db: Session, resources: ResourceManager):

    query = db.query(models.Posts)

    posts_all = query.all()
    posts_all = (
        [new_data.to_dict() for new_data in posts_all] if posts_all else posts_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"posts_all": posts_all},
    }
    return res


async def get_tags_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Tags)
    query = query.filter(and_(models.Tags.id == id))

    tags_one = query.first()

    tags_one = (
        (tags_one.to_dict() if hasattr(tags_one, "to_dict") else vars(tags_one))
        if tags_one
        else tags_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"tags_one": tags_one},
    }
    return res


async def put_tags_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PutTagsId,
):
    id: Union[int, float] = raw_data.id
    name: str = raw_data.name
    type: str = raw_data.type
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    query = db.query(models.Tags)
    query = query.filter(and_(models.Tags.id == id))
    tags_edited_record = query.first()

    if tags_edited_record:
        for key, value in {
            "id": id,
            "name": name,
            "type": type,
            "created_at_dt": created_at_dt,
        }.items():
            setattr(tags_edited_record, key, value)

        db.commit()

        db.refresh(tags_edited_record)

        tags_edited_record = (
            tags_edited_record.to_dict()
            if hasattr(tags_edited_record, "to_dict")
            else vars(tags_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"tags_edited_record": tags_edited_record},
    }
    return res


async def put_posts_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PutPostsId,
):
    id: Union[int, float] = raw_data.id
    author_id: Union[int, float] = raw_data.author_id
    title: str = raw_data.title
    slug: str = raw_data.slug
    content: str = raw_data.content
    is_published: Union[int, float] = raw_data.is_published
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    query = db.query(models.Posts)
    query = query.filter(and_(models.Posts.id == id))
    posts_edited_record = query.first()

    if posts_edited_record:
        for key, value in {
            "id": id,
            "slug": slug,
            "title": title,
            "content": content,
            "author_id": author_id,
            "is_published": is_published,
            "created_at_dt": created_at_dt,
        }.items():
            setattr(posts_edited_record, key, value)

        db.commit()

        db.refresh(posts_edited_record)

        posts_edited_record = (
            posts_edited_record.to_dict()
            if hasattr(posts_edited_record, "to_dict")
            else vars(posts_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"posts_edited_record": posts_edited_record},
    }
    return res


async def put_post_tags_post_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PutPostTagsPostId,
):
    post_id: Union[int, float] = raw_data.post_id
    tag_id: Union[int, float] = raw_data.tag_id

    query = db.query(models.PostTags)
    query = query.filter(and_(models.PostTags.post_id == post_id))
    post_tags_edited_record = query.first()

    if post_tags_edited_record:
        for key, value in {"tag_id": tag_id, "post_id": post_id}.items():
            setattr(post_tags_edited_record, key, value)

        db.commit()

        db.refresh(post_tags_edited_record)

        post_tags_edited_record = (
            post_tags_edited_record.to_dict()
            if hasattr(post_tags_edited_record, "to_dict")
            else vars(post_tags_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"post_tags_edited_record": post_tags_edited_record},
    }
    return res


async def delete_posts_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Posts)
    query = query.filter(and_(models.Posts.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        posts_deleted = record_to_delete.to_dict()
    else:
        posts_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"posts_deleted": posts_deleted},
    }
    return res


async def delete_post_tags_post_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    post_id: Union[int, float],
):

    query = db.query(models.PostTags)
    query = query.filter(and_(models.PostTags.post_id == post_id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        post_tags_deleted = record_to_delete.to_dict()
    else:
        post_tags_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"post_tags_deleted": post_tags_deleted},
    }
    return res


async def get_tryy111(request: Request, db: Session, resources: ResourceManager):
    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {},
    }
    return res


async def post_cache(
    request: Request, db: Session, resources: ResourceManager, name: str
):
    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {},
    }
    return res


async def get_cachelisttesting(
    request: Request, db: Session, resources: ResourceManager
):

    # Cache List Operation - User Provisioned (Direct Redis)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_cache_6379d22bcb0b49d3897efa873085fc5e"
        )
        credentials = resource_info["credentials"]

        # Initialize Redis client with user-provided credentials
        redis_client = redis.Redis(
            host=credentials.get("host", "localhost"),
            port=int(credentials.get("port", 6379)),
            db=int(credentials.get("database", 0)),
            decode_responses=True,
            password=credentials.get("auth_token") or credentials.get("password"),
            ssl=credentials.get("ssl_enabled", True),
        )

        # Get all keys matching pattern
        all_keys = redis_client.keys("*")

        # Implement pagination
        page = 1
        page_size = 100
        start_index = (page - 1) * page_size
        end_index = start_index + page_size
        keys_page = all_keys[start_index:end_index]

        # Get key info
        keys_info = []
        for key in keys_page:
            key_type = (
                redis_client.type(key).decode("utf-8")
                if isinstance(redis_client.type(key), bytes)
                else redis_client.type(key)
            )
            ttl = redis_client.ttl(key)
            size = (
                redis_client.memory_usage(key)
                if hasattr(redis_client, "memory_usage")
                else len(str(redis_client.get(key) or ""))
            )

            keys_info.append({"key": key, "type": key_type, "ttl": ttl, "size": size})

        returnvariable = {
            "success": True,
            "keys": keys_info,
            "total_count": len(all_keys),
            "page": page,
            "page_size": page_size,
            "total_pages": (len(all_keys) + page_size - 1) // page_size,
            "pattern": "*",
        }
    except Exception as e:
        returnvariable = {"success": False, "error": str(e), "keys": [], "pattern": "*"}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"returnvariable": returnvariable},
    }
    return res


async def get_s33333(
    request: Request, db: Session, resources: ResourceManager, key: str
):

    # S3 Download Operation - Platform Provisioned
    resource_id, resource_type = resources.get_resource_info(
        "resource_storage_68231147c2b3491da70a1747e57844d9"
    )
    api_base_path = resources.get_api_base_path(resource_type)

    try:
        async with httpx.AsyncClient() as client:

            # Generate presigned URL with expiration
            download_response = await client.get(
                f"{resources.platform_base_url}{api_base_path}/{resource_id}/files/{key}?expiration_minutes=1",
                headers=await resources.get_platform_auth_headers(),
            )

        if download_response.status_code == 200:
            response_data = download_response.json()
            file_data = response_data.get("value", {})
            return_var = {
                "success": True,
                "file_url": file_data.get("file_url"),
                "file_key": file_data.get("file_key"),
                "content_type": file_data.get("content_type"),
                "size": file_data.get("size"),
                "last_modified": file_data.get("last_modified"),
                "etag": file_data.get("etag"),
                "expires_in": file_data.get("expires_in", 1 * 60),
                "error": None,
            }
        else:
            return_var = {
                "success": False,
                "file_url": None,
                "error": download_response.text,
            }
    except Exception as e:
        return_var = {
            "success": False,
            "file_url": None,
            "error": f"Failed to download file: {str(e)}",
        }

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"return_var": return_var},
    }
    return res


async def delete_cachedeletetesting(
    request: Request, db: Session, resources: ResourceManager, name: str
):

    # Cache Delete Operation - User Provisioned (Direct Redis)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_cache_6379d22bcb0b49d3897efa873085fc5e"
        )
        credentials = resource_info["credentials"]

        # Initialize Redis client with user-provided credentials
        redis_client = redis.Redis(
            host=credentials.get("host", "localhost"),
            port=int(credentials.get("port", 6379)),
            db=int(credentials.get("database", 0)),
            decode_responses=True,
            password=credentials.get("auth_token") or credentials.get("password"),
            ssl=credentials.get("ssl_enabled", True),
        )

        existed = redis_client.exists(str(name))
        deleted_count = redis_client.delete(str(name))

        returnvar = {
            "success": True,
            "key": name,
            "existed": bool(existed),
            "deleted": bool(deleted_count),
        }
    except Exception as e:
        returnvar = {"success": False, "error": str(e), "key": name, "deleted": False}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"returnvar": returnvar},
    }
    return res


async def delete_cacheexpiretesting(
    request: Request,
    db: Session,
    resources: ResourceManager,
    name: str,
    expire: Union[int, float],
):

    # Cache Expire Operation - User Provisioned (Direct Redis)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_cache_6379d22bcb0b49d3897efa873085fc5e"
        )
        credentials = resource_info["credentials"]

        # Initialize Redis client with user-provided credentials
        redis_client = redis.Redis(
            host=credentials.get("host", "localhost"),
            port=int(credentials.get("port", 6379)),
            db=int(credentials.get("database", 0)),
            decode_responses=True,
            password=credentials.get("auth_token") or credentials.get("password"),
            ssl=credentials.get("ssl_enabled", True),
        )

        exists = redis_client.exists(str(name))
        if exists:
            result = redis_client.expire(str(name), expire)
        else:
            result = False

        returnvar = {
            "success": True,
            "key": name,
            "ttl": expire,
            "exists": bool(exists),
            "expire_set": bool(result),
        }
    except Exception as e:
        returnvar = {"success": False, "error": str(e), "key": name, "exists": False}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"returnvar": returnvar},
    }
    return res


async def post_cachetesting(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostCachetesting,
):
    name: str = raw_data.name

    # Cache Get Operation - User Provisioned (Direct Redis)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_cache_6379d22bcb0b49d3897efa873085fc5e"
        )
        credentials = resource_info["credentials"]

        # Initialize Redis client with user-provided credentials
        redis_client = redis.Redis(
            host=credentials.get("host", "localhost"),
            port=int(credentials.get("port", 6379)),
            db=int(credentials.get("database", 0)),
            decode_responses=True,
            password=credentials.get("auth_token") or credentials.get("password"),
            ssl=credentials.get("ssl_enabled", True),
        )

        value = redis_client.get(str(name))
        ttl = redis_client.ttl(str(name)) if value else -2

        return_var = {
            "success": True,
            "key": name,
            "value": value,
            "exists": value is not None,
            "ttl": ttl,
            "size": len(value.encode("utf-8")) if value else 0,
        }
    except Exception as e:
        return_var = {"success": False, "error": str(e), "key": name, "exists": False}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {
            "return_var_key": return_var["key"],
            "return_var_full": return_var,
            "return_var_value": return_var["value"],
        },
    }
    return res


async def post_job2(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostJob2,
):
    id: Union[int, float] = raw_data.id
    url: str = raw_data.url
    username: str = raw_data.username
    role: str = raw_data.role
    datetime: str = raw_data.datetime
    password: str = raw_data.password

    # Job Create - push payload to queue (credentials from resource or env)
    import os
    import json
    import logging

    logger = logging.getLogger(__name__)
    try:

        logger.info(
            f"[JOB_QUEUE_RUNTIME] Fetching queue credentials for resource_id='resource_queue_9fc253fb597c4c4e989814e1eb77b5d8'"
        )
        mq_resource_info = resources.get_resource_by_alias(
            "resource_queue_9fc253fb597c4c4e989814e1eb77b5d8"
        )
        mq_credentials = mq_resource_info["credentials"]
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Resource info: is_platform_provisioned={mq_resource_info.get('is_platform_provisioned')}"
        )
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Credentials keys present: {list(mq_credentials.keys()) if mq_credentials else 'NO_CREDENTIALS'}"
        )
        mq_host = mq_credentials.get("host", "localhost")
        mq_port = int(mq_credentials.get("port", 5672))
        mq_username = mq_credentials.get(
            "username", mq_credentials.get("user", "guest")
        )
        mq_password = mq_credentials.get("password", "guest")
        mq_vhost = mq_credentials.get("vhost", "/")
        mq_ssl = mq_credentials.get("ssl", False)
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Using credentials: host={mq_host}, port={mq_port}, username={mq_username}, vhost={mq_vhost}, ssl={mq_ssl}"
        )

        # Use amqps:// protocol for SSL connections
        mq_protocol = "amqps" if mq_ssl else "amqp"
        # Strip leading slash from vhost (CloudAMQP vhosts like '/pcrbjpql' should become 'pcrbjpql')
        import urllib.parse

        mq_vhost_clean = mq_vhost.lstrip("/") if mq_vhost else ""
        mq_vhost_encoded = urllib.parse.quote(mq_vhost_clean, safe="")
        mq_url = f"{mq_protocol}://{mq_username}:{mq_password}@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        mq_url_masked = (
            f"{mq_protocol}://{mq_username}:***@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        )
        logger.info(f"[JOB_QUEUE_RUNTIME] Connecting to: {mq_url_masked}")
        import aio_pika
        import ssl as ssl_module

        # Create SSL context for amqps:// connections
        if mq_ssl:
            ssl_context = ssl_module.create_default_context()
            # For production, you should verify certificates. For CloudAMQP and similar services, default context works.
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Using SSL/TLS connection with certificate verification"
            )
            mq_connection = await aio_pika.connect_robust(
                mq_url, ssl_context=ssl_context
            )
        else:
            mq_connection = await aio_pika.connect_robust(mq_url)
        async with mq_connection:
            mq_channel = await mq_connection.channel()
            mq_queue = await mq_channel.declare_queue(
                "queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8", durable=True
            )
            # Payload: built from payloadFields with correct types, or single form param (legacy)

            payload_value = {
                "id": int(id),
                "username": username,
                "role": role,
                "password": password,
                "datetime": datetime,
                "url": url,
            }

            await mq_channel.default_exchange.publish(
                aio_pika.Message(
                    json.dumps(payload_value).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8",
            )
        returnadgfqteafds = {
            "success": True,
            "job_name": "hafafe",
            "queue": "queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8",
        }
    except Exception as e:
        returnadgfqteafds = {
            "success": False,
            "error": str(e),
            "job_name": "hafafe",
            "queue": "queue_resource_queue_9fc253fb597c4c4e989814e1eb77b5d8",
        }

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"xx": returnadgfqteafds},
    }
    return res


async def get_alluser(request: Request, db: Session, resources: ResourceManager):

    query = db.query(models.Users)

    hellotehre = query.all()
    hellotehre = (
        [new_data.to_dict() for new_data in hellotehre] if hellotehre else hellotehre
    )

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"dsaasdf": hellotehre},
    }
    return res


async def post_cache_post(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostCachePost,
):
    name: str = raw_data.name
    value: str = raw_data.value

    # Cache Set Operation - User Provisioned (Direct Redis)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_cache_7d6eb092cb134a1d88700f56a0cbfbac"
        )
        credentials = resource_info["credentials"]

        # Initialize Redis client with user-provided credentials
        redis_client = redis.Redis(
            host=credentials.get("host", "localhost"),
            port=int(credentials.get("port", 6379)),
            db=int(credentials.get("database", 0)),
            decode_responses=True,
            password=credentials.get("auth_token") or credentials.get("password"),
            ssl=credentials.get("ssl_enabled", True),
        )

        result = redis_client.set(str(name), str(value))

        dddddddxxxx = {
            "success": bool(result),
            "key": name,
            "value": value,
            "ttl": None,
            "size": len(str(value).encode("utf-8")),
            "metadata": {},
        }
    except Exception as e:
        dddddddxxxx = {"success": False, "error": str(e), "key": name}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"afsdafs": dddddddxxxx},
    }
    return res


async def post_s3uploa2222222(
    request: Request, db: Session, resources: ResourceManager, image: UploadFile
):

    # S3 Upload Operation - User Provisioned (Direct SDK)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_storage_33ad99987d144a43ac791559ca3a9941"
        )
        credentials = resource_info["credentials"]

        # Initialize S3 client with user-provided credentials
        s3_client = boto3.client(
            "s3",
            aws_access_key_id=credentials.get("aws_access_key_id"),
            aws_secret_access_key=credentials.get("aws_secret_access_key"),
            region_name=credentials.get("region", "us-east-1"),
        )

        # Upload file to S3 bucket - stream without loading into memory
        await image.seek(0)  # Reset file pointer

        # Generate unique filename by appending UUID before the extension
        # This prevents file collisions when uploading files with the same name
        import os
        import uuid

        original_filename = image.filename
        file_name, file_ext = os.path.splitext(original_filename)
        unique_id = uuid.uuid4().hex
        unique_filename = f"{file_name}_{unique_id}{file_ext}"
        object_key = f"upload222222image/{unique_filename}"

        # Get bucket name from credentials (same pattern as api_state_parser)
        bucket_name = credentials.get("bucket_name", "")

        # Use underlying file object for streaming (boto3 handles chunked reads)
        content_type = image.content_type or "application/octet-stream"
        expires_in = 3600

        put_response = s3_client.put_object(
            Bucket=bucket_name,
            Key=object_key,
            Body=image.file,
            ContentType=content_type,
            StorageClass="STANDARD",
            Metadata={},
        )
        presigned_url = s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket_name, "Key": object_key},
            ExpiresIn=expires_in,
        )

        image_data = {
            "file_key": object_key,
            "file_url": presigned_url,
            "size": getattr(image.file, "size", None)
            or getattr(image.file, "spool_max_size", 0),
            "etag": put_response.get("ETag", "").strip('"'),
            "content_type": content_type,
            "expires_in": expires_in,
        }
    except ClientError as e:
        image_data = {"success": False, "error": str(e)}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"image_da": image_data},
    }
    return res


async def post_s3_copy(
    request: Request, db: Session, resources: ResourceManager, image: UploadFile
):

    # S3 Upload Operation - User Provisioned (Direct SDK)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_storage_cc57ac5b54c84ebcaa49c8a467c41a93"
        )
        credentials = resource_info["credentials"]

        # Initialize S3 client with user-provided credentials
        s3_client = boto3.client(
            "s3",
            aws_access_key_id=credentials.get("aws_access_key_id"),
            aws_secret_access_key=credentials.get("aws_secret_access_key"),
            region_name=credentials.get("region", "us-east-1"),
        )

        # Upload file to S3 bucket - stream without loading into memory
        await image.seek(0)  # Reset file pointer

        # Generate unique filename by appending UUID before the extension
        # This prevents file collisions when uploading files with the same name
        import os
        import uuid

        original_filename = image.filename
        file_name, file_ext = os.path.splitext(original_filename)
        unique_id = uuid.uuid4().hex
        unique_filename = f"{file_name}_{unique_id}{file_ext}"
        object_key = unique_filename

        # Get bucket name from credentials (same pattern as api_state_parser)
        bucket_name = credentials.get("bucket_name", "")

        # Use underlying file object for streaming (boto3 handles chunked reads)
        content_type = image.content_type or "application/octet-stream"
        expires_in = 3600

        put_response = s3_client.put_object(
            Bucket=bucket_name,
            Key=object_key,
            Body=image.file,
            ContentType=content_type,
            StorageClass="STANDARD",
            Metadata={},
        )
        presigned_url = s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket_name, "Key": object_key},
            ExpiresIn=expires_in,
        )

        image_data = {
            "file_key": object_key,
            "file_url": presigned_url,
            "size": getattr(image.file, "size", None)
            or getattr(image.file, "spool_max_size", 0),
            "etag": put_response.get("ETag", "").strip('"'),
            "content_type": content_type,
            "expires_in": expires_in,
        }
    except ClientError as e:
        image_data = {"success": False, "error": str(e)}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"image_url": image_data},
    }
    return res


async def post_s3uploaad11(
    request: Request, db: Session, resources: ResourceManager, image: UploadFile
):

    # S3 Upload Operation - User Provisioned (Direct SDK)
    try:
        # Get credentials from ResourceManager
        resource_info = resources.get_resource_by_alias(
            "resource_storage_33ad99987d144a43ac791559ca3a9941"
        )
        credentials = resource_info["credentials"]

        # Initialize S3 client with user-provided credentials
        s3_client = boto3.client(
            "s3",
            aws_access_key_id=credentials.get("aws_access_key_id"),
            aws_secret_access_key=credentials.get("aws_secret_access_key"),
            region_name=credentials.get("region", "us-east-1"),
        )

        # Upload file to S3 bucket - stream without loading into memory
        await image.seek(0)  # Reset file pointer

        # Generate unique filename by appending UUID before the extension
        # This prevents file collisions when uploading files with the same name
        import os
        import uuid

        original_filename = image.filename
        file_name, file_ext = os.path.splitext(original_filename)
        unique_id = uuid.uuid4().hex
        unique_filename = f"{file_name}_{unique_id}{file_ext}"
        object_key = f"upload111image/{unique_filename}"

        # Get bucket name from credentials (same pattern as api_state_parser)
        bucket_name = credentials.get("bucket_name", "")

        # Use underlying file object for streaming (boto3 handles chunked reads)
        content_type = image.content_type or "application/octet-stream"
        expires_in = 3600

        put_response = s3_client.put_object(
            Bucket=bucket_name,
            Key=object_key,
            Body=image.file,
            ContentType=content_type,
            StorageClass="STANDARD",
            Metadata={},
        )
        presigned_url = s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket_name, "Key": object_key},
            ExpiresIn=expires_in,
        )

        return_var = {
            "file_key": object_key,
            "file_url": presigned_url,
            "size": getattr(image.file, "size", None)
            or getattr(image.file, "spool_max_size", 0),
            "etag": put_response.get("ETag", "").strip('"'),
            "content_type": content_type,
            "expires_in": expires_in,
        }
    except ClientError as e:
        return_var = {"success": False, "error": str(e)}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"returnvar": return_var},
    }
    return res


async def post_xxxxxxxxx(request: Request, db: Session, resources: ResourceManager):
    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {},
    }
    return res


async def post_s3(
    request: Request, db: Session, resources: ResourceManager, image: UploadFile
):

    # S3 Upload Operation - Platform Provisioned
    resource_id, resource_type = resources.get_resource_info(
        "resource_storage_68231147c2b3491da70a1747e57844d9"
    )
    api_base_path = resources.get_api_base_path(resource_type)

    # Stream file without loading into memory
    await image.seek(0)  # Reset file pointer
    async with httpx.AsyncClient() as client:
        upload_params = {}
        upload_params["object_key"] = image.filename

        upload_response = await client.post(
            f"{resources.platform_base_url}{api_base_path}/{resource_id}/files",
            headers=await resources.get_platform_auth_headers(),
            files={
                "file": (
                    upload_params.get("object_key", image.filename),
                    image.file,
                    image.content_type,
                )
            },
            params=upload_params,
        )
        response_data = upload_response.json()
    image_data = response_data.get("value", response_data)

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"image_url": image_data},
    }
    return res
