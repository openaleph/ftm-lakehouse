from hashlib import sha256

from ftm_lakehouse.model.file import Document

CHECKSUM = sha256(b"content").hexdigest()


def test_document_to_entity():
    document = Document(
        id="file-a", checksum=CHECKSUM, name="a.pdf", mimetype="application/pdf", size=3
    )
    entity = document.to_entity("test")
    assert entity.id == "file-a"
    assert entity.schema.name == "Pages"
    assert entity.dataset.name == "test"
    assert Document.from_entity(entity) == document

    # 0 is an unknown size
    entity = document.model_copy(update={"size": 0}).to_entity()
    assert not entity.has("fileSize")
