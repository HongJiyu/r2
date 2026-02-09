#[derive(Default, Debug, Copy, Clone)]
struct User {
    // name: String,
    age: i32,
    sex: char,
}
impl User {
    fn new(name: &str, age: i32, sex: char) -> Self {
        User {
            // name: name.to_string(),
            age,
            sex,
        }
    }
}

const TEST: u32 = 1;
fn main() {
    let a = [User::default(), User::default(), User::new("name", 10, '1')];
    let test = a[2];

    println!("{:?}", a);
    {
        let x = 3;
    }
}
