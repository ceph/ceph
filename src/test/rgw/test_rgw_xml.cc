// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_xml.h"
#include "rgw_multi.h"
#include "rgw_multi_del.h"
#include "rgw_acl_s3.h"
#include "common/XMLFormatter.h"

#include <gtest/gtest.h>
#include <list>
#include <stdexcept>
#include <string>
#include <vector>

using namespace ceph;

struct NameAndStatus {
  // these are sub-tags
  std::string name;
  bool status;
  
  // intrusive XML decoding API
  bool decode_xml(XMLObj *obj) {
    if (!RGWXMLDecoder::decode_xml("Name", name, obj, true)) {
      // name is mandatory
      return false;
    }
    if (!RGWXMLDecoder::decode_xml("Status", status, obj, false)) {
      // status is optional and defaults to True
      status = true;
    }
    return true;
  }
};

struct Item {
  // these are sub-tags
  NameAndStatus name_and_status;
  int value;
  int extra_value;

  // these are attributes
  std::string date;
  std::string comment;
 
  // intrusive XML decoding API
  bool decode_xml(XMLObj *obj) {
    if (!RGWXMLDecoder::decode_xml("NameAndStatus", name_and_status, obj, true)) {
      // name amd status are mandatory
      return false;
    }
    if (!RGWXMLDecoder::decode_xml("Value", value, obj, true)) {
      // value is mandatory
      return false;
    }
    if (!RGWXMLDecoder::decode_xml("ExtraValue", extra_value, obj, false)) {
      // extra value is optional and defaults to zero
      extra_value = 0;
    }

    // date attribute is optional
    if (!obj->get_attr("Date", date)) {
      date = "no date";
    }
    // comment attribute is optional
    if (!obj->get_attr("Comment", comment)) {
      comment = "no comment";
    }

    return true;
  }
};

struct Items {
  // these are sub-tags
  std::list<Item> item_list;
  
  // intrusive XML decoding API
  bool decode_xml(XMLObj *obj) {
    do_decode_xml_obj(item_list, "Item", obj);
    return true;
  }
};

// in case of non-intrusive decoding class
// hierarchy should reflect the XML hierarchy

class NameXMLObj: public XMLObj {
protected:
  void xml_handle_data(const char *s, int len) override {
    // no need to set "data", setting "name" directly
    value.append(s, len);
  }

public:
  std::string value;
  ~NameXMLObj() override = default;
};

class StatusXMLObj: public XMLObj {
protected:
  void xml_handle_data(const char *s, int len) override {
    std::istringstream is(std::string(s, len));
    is >> std::boolalpha >> value;
  }

public:
  bool value;
  ~StatusXMLObj() override = default;
};

class NameAndStatusXMLObj: public NameAndStatus, public XMLObj {
public:
  ~NameAndStatusXMLObj() override = default;

  bool xml_end(const char *el) override {
    XMLObjIter iter = find("Name");
    NameXMLObj* _name = static_cast<NameXMLObj*>(iter.get_next());
    if (!_name) {
      // name is mandatory
      return false;
    }
    name = _name->value;
    iter = find("Status");
    StatusXMLObj* _status = static_cast<StatusXMLObj*>(iter.get_next());
    if (!_status) {
      // status is optional and defaults to True
      status = true;
    } else {
      status = _status->value;
    }
    return true;
  }
};

class ItemXMLObj: public Item, public XMLObj {
public:
  ~ItemXMLObj() override = default;
  
  bool xml_end(const char *el) override {
    XMLObjIter iter = find("NameAndStatus");
    NameAndStatusXMLObj* _name_and_status = static_cast<NameAndStatusXMLObj*>(iter.get_next());
    if (!_name_and_status) {
      // name and status are mandatory
      return false;
    }
    name_and_status = *static_cast<NameAndStatus*>(_name_and_status);
    iter = find("Value");
    XMLObj* _value = iter.get_next();
    if (!_value) {
      // value is mandatory
      return false;
    }
    try {
      value = std::stoi(_value->get_data());
    } catch (const std::exception& e) {
      return false;
    }
    iter = find("ExtraValue");
    XMLObj* _extra_value = iter.get_next();
    if (_extra_value) {
      // extra value is optional but cannot contain garbage
      try {
        extra_value = std::stoi(_extra_value->get_data());
      } catch (const std::exception& e) {
        return false;
      }
    } else {
      // if not set, it defaults to zero
      extra_value = 0;
    }

    // date attribute is optional
    if (!get_attr("Date", date)) {
      date = "no date";
    }
    // comment attribute is optional
    if (!get_attr("Comment", comment)) {
      comment = "no comment";
    }

    return true;
  }
};

class ItemsXMLObj: public Items, public XMLObj {
public:
  ~ItemsXMLObj() override = default;

  bool xml_end(const char *el) override {
    XMLObjIter iter = find("Item");
    ItemXMLObj* item_ptr = static_cast<ItemXMLObj*>(iter.get_next());
    // mandatory to have at least one item
    bool item_found = false;
    while (item_ptr) {
      item_list.push_back(*static_cast<Item*>(item_ptr));
      item_ptr = static_cast<ItemXMLObj*>(iter.get_next());
      item_found = true;
    }
    return item_found;
  }
};

class ItemsXMLParser: public RGWXMLParser {
  static const int MAX_NAME_LEN = 16;
public:
  XMLObj *alloc_obj(const char *el) override {
    if (strncmp(el, "Items", MAX_NAME_LEN) == 0) {
      items = new ItemsXMLObj;
      return items;
    } else if (strncmp(el, "Item", MAX_NAME_LEN) == 0) {
      return new ItemXMLObj;
    } else if (strncmp(el, "NameAndStatus", MAX_NAME_LEN) == 0) {
      return new NameAndStatusXMLObj;
    } else if (strncmp(el, "Name", MAX_NAME_LEN) == 0) {
      return new NameXMLObj;
    } else if (strncmp(el, "Status", MAX_NAME_LEN) == 0) {
      return new StatusXMLObj;
    }
    return nullptr;
  }
  // this is a pointer to the parsed results
  ItemsXMLObj* items;
};

static const char* good_input = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item><NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value></Item>"
                             "<Item><ExtraValue>99</ExtraValue><NameAndStatus><Name>world</Name></NameAndStatus><Value>2</Value></Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus></Item>"
                             "<Item><Value>4</Value><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus></Item>"
                           "</Items>";

static const char* expected_output = "((hello,1),1,0),((world,1),2,99),((foo,1),3,0),((bar,0),4,42),";

std::string to_string(const Items& items) {
  std::stringstream ss;
  for (const auto& item : items.item_list) {
    ss << "((" << item.name_and_status.name << "," << item.name_and_status.status << ")," << item.value << "," << item.extra_value << ")" << ",";
  }
  return ss.str();
}

std::string to_string_with_attributes(const Items& items) {
  std::stringstream ss;
  for (const auto& item : items.item_list) {
    ss << "(" << item.date << "," << item.comment << ",(" << item.name_and_status.name << "," << item.name_and_status.status << ")," 
      << item.value << "," << item.extra_value << ")" << ",";
  }
  return ss.str();
}

TEST(TestParser, BasicParsing)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(good_input, strlen(good_input), 1));
  ASSERT_EQ(parser.items->item_list.size(), 4U);
  ASSERT_STREQ(to_string(*parser.items).c_str(), expected_output);
}

static const char* malformed_input = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item><NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value><Item>"
                             "<Item><ExtraValue>99</ExtraValue><NameAndStatus><Name>world</Name></NameAndStatus><Value>2</Value></Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus></Item>"
                             "<Item><Value>4</Value><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus></Item>"
                           "</Items>";

TEST(TestParser, MalformedInput)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_FALSE(parser.parse(good_input, strlen(malformed_input), 1));
}

static const char* missing_value_input = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item><NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value></Item>"
                             "<Item><ExtraValue>99</ExtraValue><NameAndStatus><Name>world</Name></NameAndStatus><Value>2</Value></Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus></Item>"
                             "<Item><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus></Item>"
                           "</Items>";

TEST(TestParser, MissingMandatoryTag)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_FALSE(parser.parse(missing_value_input, strlen(missing_value_input), 1));
}

static const char* unknown_tag_input = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item><NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value></Item>"
                             "<Item><ExtraValue>99</ExtraValue><NameAndStatus><Name>world</Name></NameAndStatus><Value>2</Value></Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus><Kaboom>0</Kaboom></Item>"
                             "<Item><Value>4</Value><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus></Item>"
                             "<Kaboom>0</Kaboom>"
                           "</Items>";

TEST(TestParser, UnknownTag)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(unknown_tag_input, strlen(unknown_tag_input), 1));
  ASSERT_EQ(parser.items->item_list.size(), 4U);
  ASSERT_STREQ(to_string(*parser.items).c_str(), expected_output);
}

static const char* invalid_value_input = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item><NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value></Item>"
                             "<Item><ExtraValue>kaboom</ExtraValue><NameAndStatus><Name>world</Name></NameAndStatus><Value>2</Value></Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus></Item>"
                             "<Item><Value>4</Value><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus></Item>"
                           "</Items>";

TEST(TestParser, InvalidValue)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_FALSE(parser.parse(invalid_value_input, strlen(invalid_value_input), 1));
}

static const char* good_input1 = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item><NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value></Item>"
                             "<Item><ExtraValue>99</ExtraValue><NameAndStatus><Name>world</Name>";

static const char* good_input2 = "</NameAndStatus><Value>2</Value></Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus></Item>"
                             "<Item><Value>4</Value><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus></Item>"
                           "</Items>";

TEST(TestParser, MultipleChunks)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(good_input1, strlen(good_input1), 0));
  ASSERT_TRUE(parser.parse(good_input2, strlen(good_input2), 1));
  ASSERT_EQ(parser.items->item_list.size(), 4U);
  ASSERT_STREQ(to_string(*parser.items).c_str(), expected_output);
}

static const char* input_with_attributes = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<Items>"
                             "<Item Date=\"Tue Dec 27 17:21:29 2011\" Kaboom=\"just ignore\">"
                               "<NameAndStatus><Name>hello</Name></NameAndStatus><Value>1</Value>"
                             "</Item>"
                             "<Item Comment=\"hello world\">"
                               "<ExtraValue>99</ExtraValue><NameAndStatus><Name>world</Name></NameAndStatus><Value>2</Value>"
                             "</Item>"
                             "<Item><Value>3</Value><NameAndStatus><Name>foo</Name></NameAndStatus></Item>"
                             "<Item Comment=\"goodbye\" Date=\"Thu Feb 28 10:00:18 UTC 2019 \">"
                               "<Value>4</Value><ExtraValue>42</ExtraValue><NameAndStatus><Name>bar</Name><Status>False</Status></NameAndStatus>"
                             "</Item>"
                           "</Items>";

static const char* expected_output_with_attributes = "(Tue Dec 27 17:21:29 2011,no comment,(hello,1),1,0),"
                                                     "(no date,hello world,(world,1),2,99),"
                                                     "(no date,no comment,(foo,1),3,0),"
                                                     "(Thu Feb 28 10:00:18 UTC 2019 ,goodbye,(bar,0),4,42),";

TEST(TestParser, Attributes)
{  
  ItemsXMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(input_with_attributes, strlen(input_with_attributes), 1));
  ASSERT_EQ(parser.items->item_list.size(), 4U);
  ASSERT_STREQ(to_string_with_attributes(*parser.items).c_str(), 
      expected_output_with_attributes);
}

TEST(TestDecoder, BasicParsing)
{
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(good_input, strlen(good_input), 1));
  Items result;
  ASSERT_NO_THROW({
    ASSERT_TRUE(RGWXMLDecoder::decode_xml("Items", result, &parser, true));
  });
  ASSERT_EQ(result.item_list.size(), 4U);
  ASSERT_STREQ(to_string(result).c_str(), expected_output);
}

TEST(TestDecoder, MalformedInput)
{
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_FALSE(parser.parse(good_input, strlen(malformed_input), 1));
}

TEST(TestDecoder, MissingMandatoryTag)
{
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(missing_value_input, strlen(missing_value_input), 1));
  Items result;
  ASSERT_ANY_THROW({
    ASSERT_TRUE(RGWXMLDecoder::decode_xml("Items", result, &parser, true));
  });
}

TEST(TestDecoder, InvalidValue)
{
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(invalid_value_input, strlen(invalid_value_input), 1));
  Items result;
  ASSERT_ANY_THROW({
    ASSERT_TRUE(RGWXMLDecoder::decode_xml("Items", result, &parser, true));
  });
}

TEST(TestDecoder, MultipleChunks)
{  
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(good_input1, strlen(good_input1), 0));
  ASSERT_TRUE(parser.parse(good_input2, strlen(good_input2), 1));
  Items result;
  ASSERT_NO_THROW({
    ASSERT_TRUE(RGWXMLDecoder::decode_xml("Items", result, &parser, true));
  });
  ASSERT_EQ(result.item_list.size(), 4U);
  ASSERT_STREQ(to_string(result).c_str(), expected_output);
}

TEST(TestDecoder, Attributes)
{  
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(input_with_attributes, strlen(input_with_attributes), 1));
  Items result;
  ASSERT_NO_THROW({
    ASSERT_TRUE(RGWXMLDecoder::decode_xml("Items", result, &parser, true));
  });
  ASSERT_EQ(result.item_list.size(), 4U);
  ASSERT_STREQ(to_string_with_attributes(result).c_str(), 
      expected_output_with_attributes);
}

static const char* expected_xml_output = "<Items xmlns=\"https://www.ceph.com/doc/\">"
                             "<Item Order=\"0\"><NameAndStatus><Name>hello</Name><Status>True</Status></NameAndStatus><Value>0</Value></Item>"
                             "<Item Order=\"1\"><NameAndStatus><Name>hello</Name><Status>False</Status></NameAndStatus><Value>1</Value></Item>"
                             "<Item Order=\"2\"><NameAndStatus><Name>hello</Name><Status>True</Status></NameAndStatus><Value>2</Value></Item>"
                             "<Item Order=\"3\"><NameAndStatus><Name>hello</Name><Status>False</Status></NameAndStatus><Value>3</Value></Item>"
                             "<Item Order=\"4\"><NameAndStatus><Name>hello</Name><Status>True</Status></NameAndStatus><Value>4</Value></Item>"
                           "</Items>";
TEST(TestEncoder, ListWithAttrsAndNS)
{
  XMLFormatter f;
  const auto array_size = 5;
  f.open_array_section_in_ns("Items", "https://www.ceph.com/doc/");
  for (auto i = 0; i < array_size; ++i) {
    FormatterAttrs item_attrs("Order", std::to_string(i).c_str(), NULL);
    f.open_object_section_with_attrs("Item", item_attrs);
    f.open_object_section("NameAndStatus");
    encode_xml("Name", "hello", &f);
    encode_xml("Status", (i%2 == 0), &f);
    f.close_section();
    encode_xml("Value", i, &f);
    f.close_section();
  }
  f.close_section();
  std::stringstream ss;
  f.flush(ss);
  ASSERT_STREQ(ss.str().c_str(), expected_xml_output);
}

static bool parses(RGWXMLParser& parser, const std::string& doc)
{
  return parser.init() && parser.parse(doc.c_str(), doc.size(), 1);
}

// a root element and n - 1 empty children: n elements in all
static std::string elements(size_t n)
{
  std::string doc = "<r>";
  for (size_t i = 1; i < n; ++i) {
    doc += "<a/>";
  }
  return doc + "</r>";
}

static std::string nested(size_t depth)
{
  std::string doc;
  for (size_t i = 0; i < depth; ++i) {
    doc += "<a>";
  }
  for (size_t i = 0; i < depth; ++i) {
    doc += "</a>";
  }
  return doc;
}

// n attributes in all, at most per_element on each child of the root
static std::string attributes(size_t n, size_t per_element)
{
  std::string doc = "<r>";
  size_t left = n;
  while (left > 0) {
    doc += "<a";
    for (size_t j = 0; j < per_element && left > 0; ++j, --left) {
      doc += " n" + std::to_string(j) + "=\"\"";
    }
    doc += "/>";
  }
  return doc + "</r>";
}

// the end and character-data callbacks that reached the tree
struct Callbacks {
  std::vector<std::string> ends;
  std::string data;
};

class RecordingXMLObj : public XMLObj {
  Callbacks& seen;
public:
  explicit RecordingXMLObj(Callbacks& seen) : seen(seen) {}
  bool xml_end(const char *el) override {
    seen.ends.push_back(el);
    return XMLObj::xml_end(el);
  }
  void xml_handle_data(const char *s, int len) override {
    seen.data.append(s, len);
    XMLObj::xml_handle_data(s, len);
  }
};

class RecordingXMLParser : public RGWXMLParser {
  XMLObj *alloc_obj(const char *el) override {
    return new RecordingXMLObj(seen);
  }
public:
  explicit RecordingXMLParser(
      size_t max_elements = RGWXMLParser::default_max_elements,
      size_t max_attributes = RGWXMLParser::default_max_attributes)
    : RGWXMLParser(max_elements, max_attributes) {}
  Callbacks seen;
};

TEST(TestParserBounds, AcceptsElementsAtBound)
{
  RGWXMLParser parser;
  ASSERT_TRUE(parses(parser, elements(RGWXMLParser::default_max_elements)));
}

TEST(TestParserBounds, RejectsElementsOverBound)
{
  RGWXMLParser parser;
  ASSERT_FALSE(parses(parser, elements(RGWXMLParser::default_max_elements + 1)));
}

TEST(TestParserBounds, ElementBoundFromConstructor)
{
  RGWXMLParser at{10};
  ASSERT_TRUE(parses(at, elements(10)));
  RGWXMLParser over{10};
  ASSERT_FALSE(parses(over, elements(11)));
}

// the refused element has content and siblings after it, none of which may
// reach the tree once the parse is stopped
TEST(TestParserBounds, RejectsElementWithContentOverBound)
{
  RecordingXMLParser parser{2};
  ASSERT_FALSE(parses(parser, "<r><a>x</a><b>y<c/></b>z</r>"));
  EXPECT_EQ(std::vector<std::string>{"a"}, parser.seen.ends);
  EXPECT_EQ("x", parser.seen.data);
}

// libexpat reports the end of an empty element after its start handler
// stopped the parser; it must not reach the tree, for a refused root (whose
// end would find no open element) or for a child at each bound
TEST(TestParserBounds, RefusedEmptyRootReachesNoHandler)
{
  RecordingXMLParser parser{0};
  ASSERT_FALSE(parses(parser, "<a/>"));
  EXPECT_TRUE(parser.seen.ends.empty());
  EXPECT_TRUE(parser.seen.data.empty());
}

TEST(TestParserBounds, RefusedEmptyElementAtElementBoundReachesNoHandler)
{
  RecordingXMLParser parser{1};
  ASSERT_FALSE(parses(parser, "<r><a/>x</r>"));
  EXPECT_TRUE(parser.seen.ends.empty());
  EXPECT_TRUE(parser.seen.data.empty());
}

TEST(TestParserBounds, RefusedEmptyElementAtDepthBoundReachesNoHandler)
{
  std::string doc;
  for (size_t i = 0; i < RGWXMLParser::max_depth; ++i) {
    doc += "<a>";
  }
  doc += "<b/>x";
  for (size_t i = 0; i < RGWXMLParser::max_depth; ++i) {
    doc += "</a>";
  }
  RecordingXMLParser parser;
  ASSERT_FALSE(parses(parser, doc));
  EXPECT_TRUE(parser.seen.ends.empty());
  EXPECT_TRUE(parser.seen.data.empty());
}

TEST(TestParserBounds, RefusedEmptyElementAtAttributeBoundReachesNoHandler)
{
  RecordingXMLParser parser{RGWXMLParser::default_max_elements, 1};
  ASSERT_FALSE(parses(parser, "<r><a m=\"\" n=\"\"/>x</r>"));
  EXPECT_TRUE(parser.seen.ends.empty());
  EXPECT_TRUE(parser.seen.data.empty());
}

// parse() may be called again with the next part of the body; once a bound
// refused the document, it fails and adds nothing to the tree
TEST(TestParserBounds, ParseAfterRefusalFails)
{
  RecordingXMLParser parser{2};
  ASSERT_TRUE(parser.init());
  const std::string first = "<r><a>x</a><b/>";
  ASSERT_FALSE(parser.parse(first.c_str(), first.size(), 0));
  const std::string second = "<c>y</c></r>";
  ASSERT_FALSE(parser.parse(second.c_str(), second.size(), 1));
  EXPECT_EQ(std::vector<std::string>{"a"}, parser.seen.ends);
  EXPECT_EQ("x", parser.seen.data);
}

TEST(TestParserBounds, AcceptsDepthAtBound)
{
  RGWXMLParser parser;
  ASSERT_TRUE(parses(parser, nested(RGWXMLParser::max_depth)));
}

TEST(TestParserBounds, RejectsDepthOverBound)
{
  RGWXMLParser parser;
  ASSERT_FALSE(parses(parser, nested(RGWXMLParser::max_depth + 1)));
}

// depth counts open elements only: closed siblings do not add to it
TEST(TestParserBounds, DepthIsNotElementCount)
{
  std::string doc = "<r>";
  for (size_t i = 0; i < 2 * RGWXMLParser::max_depth; ++i) {
    doc += "<a><b/></a>";
  }
  doc += "</r>";
  RGWXMLParser parser;
  ASSERT_TRUE(parses(parser, doc));
}

TEST(TestParserBounds, AcceptsAttributesAtBound)
{
  RGWXMLParser parser;
  ASSERT_TRUE(parses(parser,
                     attributes(RGWXMLParser::default_max_attributes, 1000)));
}

TEST(TestParserBounds, RejectsAttributesOverBound)
{
  RGWXMLParser parser;
  ASSERT_FALSE(parses(parser,
                      attributes(RGWXMLParser::default_max_attributes + 1, 1000)));
}

TEST(TestParserBounds, RejectsAttributesOfOneElementOverBound)
{
  RGWXMLParser parser;
  ASSERT_FALSE(parses(parser,
                      attributes(RGWXMLParser::default_max_attributes + 1,
                                 RGWXMLParser::default_max_attributes + 1)));
}

TEST(TestParserBounds, AttributeBoundFromConstructor)
{
  RGWXMLParser at{RGWXMLParser::default_max_elements, 10};
  ASSERT_TRUE(parses(at, attributes(10, 3)));
  RGWXMLParser over{RGWXMLParser::default_max_elements, 10};
  ASSERT_FALSE(parses(over, attributes(11, 3)));
}

// every element a Part may carry, eight per part: at the default
// rgw_multipart_part_upload_limit of 10000 that is 80001 elements, more than
// default_max_elements
static std::string complete_multipart_upload(uint64_t parts)
{
  std::string doc = "<CompleteMultipartUpload "
    "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
  for (uint64_t i = 1; i <= parts; ++i) {
    doc += "<Part><PartNumber>" + std::to_string(i) + "</PartNumber>"
      "<ETag>\"0123456789abcdef0123456789abcdef\"</ETag>"
      "<ChecksumCRC32>AAAAAA==</ChecksumCRC32>"
      "<ChecksumCRC32C>AAAAAA==</ChecksumCRC32C>"
      "<ChecksumCRC64NVME>AAAAAAAAAAA=</ChecksumCRC64NVME>"
      "<ChecksumSHA1>AAAAAAAAAAAAAAAAAAAAAAAAAAA=</ChecksumSHA1>"
      "<ChecksumSHA256>AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=</ChecksumSHA256>"
      "</Part>";
  }
  return doc + "</CompleteMultipartUpload>";
}

TEST(TestParserBounds, AcceptsLargestCompleteMultipartUpload)
{
  constexpr uint64_t max_parts = 10000;
  RGWMultiXMLParser parser{max_parts};
  ASSERT_TRUE(parses(parser, complete_multipart_upload(max_parts)));
  auto upload = static_cast<RGWMultiCompleteUpload*>(
      parser.find_first("CompleteMultipartUpload"));
  ASSERT_NE(nullptr, upload);
  EXPECT_EQ(max_parts, upload->parts.size());
}

TEST(TestParserBounds, CompleteMultipartUploadBoundFollowsPartLimit)
{
  constexpr uint64_t max_parts = 10000;
  RGWMultiXMLParser unscaled;
  ASSERT_FALSE(parses(unscaled, complete_multipart_upload(max_parts)));
  RGWMultiXMLParser over{max_parts};
  ASSERT_FALSE(parses(over, complete_multipart_upload(max_parts + 1)));
}

// every element an Object may carry, six per object with Quiet and the root
static std::string delete_objects(uint64_t objects)
{
  std::string doc = "<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<Quiet>true</Quiet>";
  for (uint64_t i = 0; i < objects; ++i) {
    doc += "<Object><Key>prefix/key-" + std::to_string(i) + "</Key>"
      "<VersionId>3sL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY+MTRCxf3vjVBH40Nr8X8gdRQBpUMLUo</VersionId>"
      "<ETag>\"0123456789abcdef0123456789abcdef\"</ETag>"
      "<LastModifiedTime>2026-11-20T00:00:00.000Z</LastModifiedTime>"
      "<Size>1024</Size></Object>";
  }
  return doc + "</Delete>";
}

// a raised rgw_delete_multi_obj_max_num: 20000 objects need 120002
// elements, more than default_max_elements
TEST(TestParserBounds, AcceptsLargestDeleteObjects)
{
  constexpr uint64_t max_objects = 20000;
  RGWMultiDelXMLParser parser{max_objects};
  ASSERT_TRUE(parses(parser, delete_objects(max_objects)));
  auto del = static_cast<RGWMultiDelDelete*>(parser.find_first("Delete"));
  ASSERT_NE(nullptr, del);
  EXPECT_EQ(max_objects, del->objects.size());
  EXPECT_TRUE(del->is_quiet());
}

TEST(TestParserBounds, DeleteObjectsBoundFollowsObjectLimit)
{
  constexpr uint64_t max_objects = 20000;
  RGWMultiDelXMLParser unscaled;
  ASSERT_FALSE(parses(unscaled, delete_objects(max_objects)));
  RGWMultiDelXMLParser over{max_objects};
  ASSERT_FALSE(parses(over, delete_objects(max_objects + 1)));
}

// every element and attribute a grant may carry: five elements and two
// attributes per CanonicalUser grant, five and two for the rest of the
// policy, with xmlns:xsi declared on the root as well
static std::string access_control_policy(uint64_t grants,
                                         const std::string& root_attrs = "")
{
  std::string doc = "<AccessControlPolicy "
    "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\" "
    "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"" + root_attrs + ">"
    "<Owner><ID>owner</ID><DisplayName>Owner</DisplayName></Owner>"
    "<AccessControlList>";
  for (uint64_t i = 0; i < grants; ++i) {
    doc += "<Grant><Grantee "
      "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" "
      "xsi:type=\"CanonicalUser\"><ID>user-" + std::to_string(i) + "</ID>"
      "<DisplayName>User " + std::to_string(i) + "</DisplayName></Grantee>"
      "<Permission>FULL_CONTROL</Permission></Grant>";
  }
  return doc + "</AccessControlList></AccessControlPolicy>";
}

static size_t count_grants(RGWXMLParser& parser)
{
  XMLObj* policy = parser.find_first("AccessControlPolicy");
  XMLObj* acl = policy ? policy->find_first("AccessControlList") : nullptr;
  if (!acl) {
    return 0;
  }
  size_t n = 0;
  auto iter = acl->find("Grant");
  while (iter.get_next()) {
    ++n;
  }
  return n;
}

// the default rgw_acl_grants_max_num
TEST(TestParserBounds, AcceptsLargestAccessControlPolicy)
{
  constexpr uint64_t max_grants = 100;
  RGWACLXMLParser_S3 parser{max_grants};
  ASSERT_TRUE(parses(parser, access_control_policy(max_grants)));
  EXPECT_EQ(max_grants, count_grants(parser));
}

// a raised rgw_acl_grants_max_num: 20000 grants need 100005 elements and
// 40002 attributes, more than both defaults
TEST(TestParserBounds, AcceptsLargestAccessControlPolicyAtRaisedGrantLimit)
{
  constexpr uint64_t max_grants = 20000;
  RGWACLXMLParser_S3 parser{max_grants};
  ASSERT_TRUE(parses(parser, access_control_policy(max_grants)));
  EXPECT_EQ(max_grants, count_grants(parser));
}

TEST(TestParserBounds, AccessControlPolicyBoundsFollowGrantLimit)
{
  constexpr uint64_t max_grants = 20000;
  RGWACLXMLParser_S3 unscaled{100};
  ASSERT_FALSE(parses(unscaled, access_control_policy(max_grants)));
  // the element bound refuses the extra grant's Grant element
  RGWACLXMLParser_S3 elements_over{max_grants};
  ASSERT_FALSE(parses(elements_over, access_control_policy(max_grants + 1)));
  // one attribute more than the policy carries, with no element more
  RGWACLXMLParser_S3 attributes_over{max_grants};
  ASSERT_FALSE(parses(attributes_over,
                      access_control_policy(max_grants, " a=\"\"")));
}
