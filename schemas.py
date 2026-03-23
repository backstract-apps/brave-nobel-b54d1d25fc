from pydantic import BaseModel,Field,field_validator

import datetime

import uuid

from typing import Any, Dict, List,Optional,Tuple,Union

import re

class Users(BaseModel):
    username: Optional[str]=None
    password_hash: Optional[str]=None
    role: Optional[str]=None
    created_at_dt: Optional[Any]=None


class ReadUsers(BaseModel):
    username: Optional[str]=None
    password_hash: Optional[str]=None
    role: Optional[str]=None
    created_at_dt: Optional[Any]=None
    class Config:
        from_attributes = True


class Posts(BaseModel):
    author_id: Optional[Union[int, float]]=None
    title: Optional[str]=None
    slug: Optional[str]=None
    content: Optional[str]=None
    is_published: Optional[Union[int, float]]=None
    created_at_dt: Optional[Any]=None


class ReadPosts(BaseModel):
    author_id: Optional[Union[int, float]]=None
    title: Optional[str]=None
    slug: Optional[str]=None
    content: Optional[str]=None
    is_published: Optional[Union[int, float]]=None
    created_at_dt: Optional[Any]=None
    class Config:
        from_attributes = True


class Tags(BaseModel):
    name: Optional[str]=None
    type: Optional[str]=None
    created_at_dt: Optional[Any]=None


class ReadTags(BaseModel):
    name: Optional[str]=None
    type: Optional[str]=None
    created_at_dt: Optional[Any]=None
    class Config:
        from_attributes = True


class PostTags(BaseModel):
    post_id: int
    tag_id: int


class ReadPostTags(BaseModel):
    post_id: int
    tag_id: int
    class Config:
        from_attributes = True


class Comments(BaseModel):
    post_id: Optional[Union[int, float]]=None
    author_name: Optional[str]=None
    content: Optional[str]=None
    created_at_dt: Optional[Any]=None


class ReadComments(BaseModel):
    post_id: Optional[Union[int, float]]=None
    author_name: Optional[str]=None
    content: Optional[str]=None
    created_at_dt: Optional[Any]=None
    class Config:
        from_attributes = True




class PostCachesettest(BaseModel):
    name: str = Field(..., max_length=100)
    value: str = Field(..., max_length=100)

    class Config:
        from_attributes = True



class PostPosts(BaseModel):
    author_id: Optional[Union[int, float]]=None
    title: Optional[str]=None
    slug: Optional[str]=None
    content: Optional[str]=None
    is_published: Optional[Union[int, float]]=None
    created_at_dt: Optional[str]=None

    class Config:
        from_attributes = True



class PostPostTags(BaseModel):
    post_id: Union[int, float] = Field(...)
    tag_id: Union[int, float] = Field(...)

    class Config:
        from_attributes = True



class PostTags(BaseModel):
    name: Optional[str]=None
    type: Optional[str]=None
    created_at_dt: Optional[str]=None

    class Config:
        from_attributes = True



class PostComments(BaseModel):
    post_id: Optional[Union[int, float]]=None
    author_name: Optional[str]=None
    content: Optional[str]=None
    created_at_dt: Optional[str]=None

    class Config:
        from_attributes = True



class PutCommentsId(BaseModel):
    id: Union[int, float] = Field(...)
    post_id: Optional[Union[int, float]]=None
    author_name: Optional[str]=None
    content: Optional[str]=None
    created_at_dt: Optional[str]=None

    class Config:
        from_attributes = True



class PutTagsId(BaseModel):
    id: Union[int, float] = Field(...)
    name: Optional[str]=None
    type: Optional[str]=None
    created_at_dt: Optional[str]=None

    class Config:
        from_attributes = True



class PutPostsId(BaseModel):
    id: Union[int, float] = Field(...)
    author_id: Optional[Union[int, float]]=None
    title: Optional[str]=None
    slug: Optional[str]=None
    content: Optional[str]=None
    is_published: Optional[Union[int, float]]=None
    created_at_dt: Optional[str]=None

    class Config:
        from_attributes = True



class PutPostTagsPostId(BaseModel):
    post_id: Union[int, float] = Field(...)
    tag_id: Union[int, float] = Field(...)

    class Config:
        from_attributes = True



class PostCachetesting(BaseModel):
    name: str = Field(..., max_length=100)

    class Config:
        from_attributes = True



class PostJob2(BaseModel):
    id: Union[int, float] = Field(...)
    url: str = Field(..., max_length=100)
    username: str = Field(..., max_length=100)
    role: str = Field(..., max_length=100)
    datetime: str = Field(..., max_length=100)
    password: str = Field(..., max_length=100)

    class Config:
        from_attributes = True



class PostCachePost(BaseModel):
    name: str = Field(..., max_length=100)
    value: str = Field(..., max_length=100)

    class Config:
        from_attributes = True



# Query Parameter Validation Schemas

class DeleteDeletes333QueryParams(BaseModel):
    """Query parameter validation for delete_deletes333"""
    key: Optional[str] = Field(None)

    class Config:
        populate_by_name = True


class GetPostsIdQueryParams(BaseModel):
    """Query parameter validation for get_posts_id"""
    id: int = Field(..., ge=1, description="Id")

    class Config:
        populate_by_name = True


class GetPostTagsPostIdQueryParams(BaseModel):
    """Query parameter validation for get_post_tags_post_id"""
    post_id: Optional[Union[int, float]] = Field(None)

    class Config:
        populate_by_name = True


class GetCommentsIdQueryParams(BaseModel):
    """Query parameter validation for get_comments_id"""
    id: int = Field(..., ge=1, description="Id")

    class Config:
        populate_by_name = True


class DeleteCommentsIdQueryParams(BaseModel):
    """Query parameter validation for delete_comments_id"""
    id: int = Field(..., ge=1, description="Id")

    class Config:
        populate_by_name = True


class DeleteTagsIdQueryParams(BaseModel):
    """Query parameter validation for delete_tags_id"""
    id: int = Field(..., ge=1, description="Id")

    class Config:
        populate_by_name = True


class GetTagsIdQueryParams(BaseModel):
    """Query parameter validation for get_tags_id"""
    id: int = Field(..., ge=1, description="Id")

    class Config:
        populate_by_name = True


class DeletePostsIdQueryParams(BaseModel):
    """Query parameter validation for delete_posts_id"""
    id: int = Field(..., ge=1, description="Id")

    class Config:
        populate_by_name = True


class DeletePostTagsPostIdQueryParams(BaseModel):
    """Query parameter validation for delete_post_tags_post_id"""
    post_id: Optional[Union[int, float]] = Field(None)

    class Config:
        populate_by_name = True


class GetS33333QueryParams(BaseModel):
    """Query parameter validation for get_s33333"""
    key: Optional[str] = Field(None)

    class Config:
        populate_by_name = True


class DeleteCachedeletetestingQueryParams(BaseModel):
    """Query parameter validation for delete_cachedeletetesting"""
    name: Optional[str] = Field(None)

    class Config:
        populate_by_name = True


class DeleteCacheexpiretestingQueryParams(BaseModel):
    """Query parameter validation for delete_cacheexpiretesting"""
    name: Optional[str] = Field(None)
    expire: Optional[Union[int, float]] = Field(None)

    class Config:
        populate_by_name = True
