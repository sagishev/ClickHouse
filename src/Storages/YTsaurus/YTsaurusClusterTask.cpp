#include "config.h"

#if USE_YTSAURUS

#include <Storages/YTsaurus/YTsaurusClusterTask.h>

#include <Common/Exception.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

String YTsaurusClusterTask::serialize() const
{
    Poco::JSON::Object object;
    object.set("path", path);
    object.set("ranges", ranges_attribute);
    object.set("transaction_id", transaction_id);
    return object.stringify();
}

YTsaurusClusterTask YTsaurusClusterTask::deserialize(const String & data)
{
    try
    {
        Poco::JSON::Parser parser;
        Poco::JSON::Object::Ptr object = parser.parse(data).extract<Poco::JSON::Object::Ptr>();
        return YTsaurusClusterTask{
            .path = object->getValue<String>("path"),
            .ranges_attribute = object->getValue<String>("ranges"),
            .transaction_id = object->getValue<String>("transaction_id"),
        };
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse a ytsaurusCluster read task: {}", e.displayText());
    }
}

}

#endif
