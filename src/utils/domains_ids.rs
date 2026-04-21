use serde::{Deserialize, Serialize};


#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct PermID(String);

macro_rules! implement_id {
    ($type:ident) => {
        impl $type
        {
            pub fn new() -> Self
            {
                Self(uuid::Uuid::new_v4().to_string())
            }

            pub fn from_string(id: String) -> Self
            {
                Self(id)
            }

            pub fn value(&self) -> &str
            {
                &self.0
            }

            pub fn parse_str(s: &str) -> Result<Self, String>
            {
                Ok(Self(s.to_string()))
            }
        }

        impl From<String> for $type
        {
            fn from(id: String) -> Self
            {
                Self(id)
            }
        }

        impl From<$type> for String
        {
            fn from(id: $type) -> String
            {
                id.0
            }
        }
    };
}


implement_id!(PermID);

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct AgencyID(String);
implement_id!(AgencyID);

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct TenantID(String);
implement_id!(TenantID);

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct MembershipID(String);
implement_id!(MembershipID);

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct PhoneID(String);
implement_id!(PhoneID);

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct AddressID(String);
implement_id!(AddressID);

impl std::fmt::Display for PermID
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result
    {
        write!(f, "{}", self.0)
    }
}

macro_rules! implement_display {
    ($type:ident) => {
        impl std::fmt::Display for $type
        {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result
            {
                write!(f, "{}", self.0)
            }
        }
    };
}

implement_display!(AgencyID);
implement_display!(TenantID);
implement_display!(MembershipID);
implement_display!(PhoneID);
implement_display!(AddressID);
